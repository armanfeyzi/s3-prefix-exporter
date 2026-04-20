#!/bin/bash
set -e

# Build script for S3 Prefix Exporter Docker image

# Configuration
IMAGE_NAME="s3-prefix-exporter"
REGISTRY="${DOCKER_REGISTRY:-armanfeyzi}"
VERSION="${VERSION:-latest}"
FULL_IMAGE_NAME="${REGISTRY}/${IMAGE_NAME}:${VERSION}"

echo "Building Docker image: ${FULL_IMAGE_NAME}"

# Build the Docker image
docker build \
    --tag "${IMAGE_NAME}:${VERSION}" \
    --tag "${IMAGE_NAME}:latest" \
    --tag "${FULL_IMAGE_NAME}" \
    --label "org.opencontainers.image.title=S3 Prefix Exporter" \
    --label "org.opencontainers.image.description=Prometheus exporter for S3 prefix metrics" \
    --label "org.opencontainers.image.version=${VERSION}" \
    --label "org.opencontainers.image.created=$(date -u +'%Y-%m-%dT%H:%M:%SZ')" \
    .

echo "Docker image built successfully: ${FULL_IMAGE_NAME}"

# Optional: Push to registry
if [[ "${PUSH_IMAGE:-false}" == "true" ]]; then
    echo "Pushing image to registry..."
    docker push "${FULL_IMAGE_NAME}"
    echo "Image pushed successfully"
fi

echo "   Build complete!"
echo "   Local image: ${IMAGE_NAME}:${VERSION}"
echo "   Registry image: ${FULL_IMAGE_NAME}"