pipeline {
    agent any

    environment {
        GATEWAY_IMAGE  = 'acsa-gateway'
        MOCK_IMAGE     = 'acsa-mock-service'
        K8S_NAMESPACE  = 'api-gateway'
        CARGO_TERM_COLOR = 'always'
    }

    stages {
        stage('Checkout') {
            steps {
                checkout scm
            }
        }

        stage('Code Quality (fmt & clippy)') {
            parallel {
                stage('gateway-rs lint') {
                    steps {
                        dir('gateway-rs') {
                            sh 'cargo fmt --all -- --check'
                            sh 'cargo clippy --workspace --all-targets -- -D warnings'
                        }
                    }
                }
                stage('mock-service lint') {
                    steps {
                        dir('mock-service') {
                            sh 'cargo fmt --all -- --check'
                            sh 'cargo clippy --all-targets -- -D warnings'
                        }
                    }
                }
            }
        }

        stage('Automated Tests') {
            parallel {
                stage('gateway-rs tests') {
                    steps {
                        dir('gateway-rs') {
                            sh 'cargo test --workspace'
                        }
                    }
                }
                stage('mock-service tests') {
                    steps {
                        dir('mock-service') {
                            sh 'cargo test'
                        }
                    }
                }
            }
        }

        stage('Build Docker Images') {
            steps {
                sh "docker build -t ${GATEWAY_IMAGE}:${BUILD_NUMBER} -t ${GATEWAY_IMAGE}:latest gateway-rs"
                sh "docker build -t ${MOCK_IMAGE}:${BUILD_NUMBER} -t ${MOCK_IMAGE}:latest mock-service"
            }
        }

        stage('Deploy to Kubernetes') {
            steps {
                sh 'kubectl apply -f deploy/k8s/'
                sh "kubectl rollout status statefulset/postgres -n ${K8S_NAMESPACE} --timeout=120s"
                sh "kubectl rollout status statefulset/mock-service -n ${K8S_NAMESPACE} --timeout=120s"
                sh "kubectl rollout status deployment/gateway -n ${K8S_NAMESPACE} --timeout=120s"
            }
        }

        stage('Post-Deploy Smoke Check') {
            steps {
                sh 'kubectl get pods,svc,hpa -n ${K8S_NAMESPACE}'
                sh '''
                    curl -fsS http://127.0.0.1:30081/health
                    curl -fsS http://127.0.0.1:30081/ready
                    curl -fsS http://127.0.0.1:30080/api/v1/demo/smoke
                '''
            }
        }
    }

    post {
        always {
            echo "Pipeline #${BUILD_NUMBER} finished with status: ${currentBuild.currentResult}"
        }
    }
}
