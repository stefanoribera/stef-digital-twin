// =============================================================================
// STEF-TWIN: PIPELINE AS CODE DECLARATIVO EOSC-SYNERGY D3.2 (SQAaaS / JePL)
// =============================================================================
// Referencia Normativa: EOSC-Synergy EU Deliverable D3.2 (Listado 3.1 y Anexo B)
// Mecanica de Orquestacion:
//   1. Carga la biblioteca compartida oficial indigo-dc/jenkins-pipeline-library
//      fijada en la rama estable release/2.1.0 para reproducibilidad CI/CD.
//   2. pipelineConfig() valida la sintaxis JSON Schema de .sqa/config.yml.
//   3. buildStages(projectConfig) despliega dinamicamente los contenedores
//      declarados en docker-compose.yml y ejecuta las 5 puertas de calidad
//      (qc_style, qc_security, qc_coverage, qc_functional, qc_doc).
//   4. cleanWs() purga artefactos efimeros al finalizar cada ejecucion.
// =============================================================================

@Library(['github.com/indigo-dc/jenkins-pipeline-library@release/2.1.0']) _

def projectConfig

pipeline {
    agent any

    stages {
        stage('SQA Baseline Dynamic Stages') {
            steps {
                script {
                    projectConfig = pipelineConfig()
                    buildStages(projectConfig)
                }
            }
            post {
                cleanup {
                    cleanWs()
                }
            }
        }
    }
}