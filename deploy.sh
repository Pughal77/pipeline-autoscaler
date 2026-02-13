#!/bin/bash

# 1. Configuration - Set your image names here
S1_IMAGE="my-pipeline/service-one:latest"
S2_IMAGE="my-pipeline/service-two:latest"
S3_IMAGE="my-pipeline/service-three:latest"

echo "🚀 Starting Pipeline Deployment..."

# 2. Point Docker to the K8s cluster (ONLY if using Minikube)
# If using Docker Desktop, you can comment this line out.
if command -v minikube &> /dev/null; then
    echo "🐳 Pointing Docker to Minikube..."
    eval $(minikube docker-env)
fi

# 3. Build Images
echo "📦 Building Service One..."
docker build -t $S1_IMAGE ./service-one

echo "📦 Building Service Two..."
docker build -t $S2_IMAGE ./service-two

echo "📦 Building Service Three..."
docker build -t $S3_IMAGE ./service-three

# 4. Apply KEDA (In case it's not there)
echo "⚙️  Ensuring KEDA is installed..."
kubectl apply --server-side -f https://github.com/kedacore/keda/releases/download/v2.12.0/keda-2.12.0.yaml

# 5. Deploy to Kubernetes
echo "☁️  Applying Kubernetes Manifests..."
kubectl apply -f pipeline.yaml

# 6. Status Check
echo "✅ Deployment complete! Watching pods..."
kubectl get pods -w