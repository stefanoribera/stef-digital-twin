"""Firewall ASGI de nivel 0 para acotar memoria de entrada antes del parseo JSON.

Fisica de Sistemas y Mitigacion DoS:
    1. FastAPI lee y deserializa el cuerpo HTTP completo ANTES de ejecutar
       dependencias de seguridad como Depends(require_api_key). Sin un
       middleware ASGI puro, un atacante no autenticado puede enviar flujos
       de varios GiB (Content-Length falso o Transfer-Encoding: chunked) y
       agotar la memoria RAM del contenedor Tier-0 (OOMKill).
    2. Las clausuras anidadas del monolito original se reemplazan por clases
       planas con __slots__ (_LimitedReceiveProxy y _TrackingSendProxy) para
       cumplir la invariante de AST plano y reducir asignaciones en el heap.
"""

from http import HTTPStatus

from fastapi import HTTPException
from starlette.types import ASGIApp, Message, Receive, Scope, Send

REJECT_PAYLOAD_BYTES = b'{"detail":"Cuerpo HTTP excede el limite permitido por la pasarela Tier-0."}'


class _BodyTooLarge(HTTPException):
    """Excepcion interna que atraviesa intacta el envoltorio de cuerpo de FastAPI."""

    def __init__(self) -> None:
        super().__init__(
            status_code=int(HTTPStatus.REQUEST_ENTITY_TOO_LARGE),
            detail="Cuerpo HTTP excede el limite permitido por la pasarela Tier-0.",
        )


class _LimitedReceiveProxy:
    """Interceptor ASGI con estado en __slots__ para cortar flujos chunked excesivos."""

    __slots__ = ("_receive", "_max_bytes", "_received")

    def __init__(self, receive: Receive, max_bytes: int) -> None:
        self._receive = receive
        self._max_bytes = int(max_bytes)
        self._received = 0

    async def __call__(self) -> Message:
        message = await self._receive()
        if message.get("type") == "http.request":
            chunk = message.get("body", b"")
            self._received += len(chunk)
            if self._received > self._max_bytes:
                raise _BodyTooLarge()
        return message


class _TrackingSendProxy:
    """Interceptor ASGI con estado en __slots__ para detectar inicio de respuesta."""

    __slots__ = ("_send", "response_started")

    def __init__(self, send: Send) -> None:
        self._send = send
        self.response_started = False

    async def __call__(self, message: Message) -> None:
        if message.get("type") == "http.response.start":
            self.response_started = True
        await self._send(message)


class BodySizeLimitMiddleware:
    """Rechaza peticiones HTTP cuyo cuerpo supere max_bytes antes o durante la lectura."""

    def __init__(self, app: ASGIApp, max_bytes: int) -> None:
        if int(max_bytes) <= 0:
            raise ValueError(f"max_bytes debe ser un entero positivo; recibido: {max_bytes}.")
        self.app = app
        self.max_bytes = int(max_bytes)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        headers_map = dict(scope.get("headers") or [])
        declared_length = headers_map.get(b"content-length")
        if declared_length is not None:
            if not declared_length.isdigit() or int(declared_length) > self.max_bytes:
                await self.reject_request(send)
                return

        limited_receive = _LimitedReceiveProxy(receive=receive, max_bytes=self.max_bytes)
        tracking_send = _TrackingSendProxy(send=send)

        try:
            await self.app(scope, limited_receive, tracking_send)
        except _BodyTooLarge:
            if not tracking_send.response_started:
                await self.reject_request(send)

    @staticmethod
    async def reject_request(send: Send) -> None:
        """Emite una respuesta determinista HTTP 413 directamente al socket ASGI."""
        content_len = str(len(REJECT_PAYLOAD_BYTES)).encode("ascii")
        await send(
            {
                "type": "http.response.start",
                "status": int(HTTPStatus.REQUEST_ENTITY_TOO_LARGE),
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", content_len),
                ],
            }
        )
        await send({"type": "http.response.body", "body": REJECT_PAYLOAD_BYTES})