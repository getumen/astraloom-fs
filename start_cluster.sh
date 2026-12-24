#!/bin/bash

# Quick start script for Rust Hadoop DFS

set -e

echo "🚀 Starting Rust Hadoop DFS Cluster"
echo "===================================="

# Certificates for mutual TLS inside the cluster
bash "$(dirname "$0")/test_scripts/generate_certs.sh"

# The S3 gateway encrypts every object and needs a master key; a new one is
# generated unless SSE_MASTER_KEY is set. Keep it to read the data after a restart.
# The key pair for the S3 API is generated, too, unless S3_ACCESS_KEY and
# S3_SECRET_KEY are set.
source "$(dirname "$0")/test_scripts/lib/gateway.sh"

# Build the Docker image
echo "📦 Building Docker image..."
docker compose build

# Start all services
echo "🏃 Starting services..."
docker compose up -d

# Wait for services to be ready
echo "⏳ Waiting for services to start..."
sleep 10

# Check service status
echo ""
echo "📊 Service Status:"
docker compose ps

echo ""
echo "✅ Cluster is ready!"
echo ""
echo "S3 API: http://localhost:9000, with the keys of this run:"
echo "  export AWS_ACCESS_KEY_ID=$S3_ACCESS_KEY AWS_SECRET_ACCESS_KEY=$S3_SECRET_KEY AWS_DEFAULT_REGION=$AWS_DEFAULT_REGION"
echo ""
echo "Available commands:"
echo "  - Upload file:   docker cp file.txt dfs-master1:/tmp/file.txt && docker exec dfs-master1 /app/dfs_cli --config-servers config-server:50050 put /tmp/file.txt /file.txt"
echo "  - List files:    docker exec dfs-master1 /app/dfs_cli --config-servers config-server:50050 ls"
echo "  - Download file: docker exec dfs-master1 /app/dfs_cli --config-servers config-server:50050 get /file.txt /tmp/downloaded.txt"
echo "  - Run chaos test: bash test_scripts/chaos_test.sh"
echo "  - Stop cluster:  docker compose down"
echo "  - View logs:     docker compose logs -f [service_name]"
