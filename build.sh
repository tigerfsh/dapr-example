#!/bin/bash
set -e

REGISTRY="${REGISTRY:-localhost/dapr-demo}"
TAG="${TAG:-latest}"

services=(
  "inventory-service"
  "payment-service"
  "flash-sale"
  "notification-service"
  "order-orchestrator"
  "warehouse-actor"
  "report-scheduler"
  "api-gateway"
)

cd "$(dirname "$0")"

for svc in "${services[@]}"; do
  echo "=== Building $svc ==="
  docker build -f "Dockerfile.$svc" -t "$REGISTRY/$svc:$TAG" .
done

echo ""
echo "=== All images built ==="
echo "To push: docker push $REGISTRY/<service>:$TAG"
echo ""
echo "=== Deploy to k3s ==="
echo "1. Ensure Dapr is installed: dapr init -k"
echo "2. kubectl apply -f k8s/namespace.yaml"
echo "3. kubectl apply -f k8s/redis.yaml"
echo "4. kubectl apply -f k8s/secrets.yaml"
echo "5. kubectl apply -f k8s/dapr-config.yaml"
echo "6. kubectl apply -f k8s/components.yaml"
echo "7. kubectl apply -f k8s/resiliency.yaml"
echo "8. kubectl apply -f k8s/otel-collector.yaml"
echo "9. kubectl apply -f k8s/*.yaml"
