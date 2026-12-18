#!/bin/bash

# Quick start script for Rust Hadoop DFS

set -e

echo "🚀 Starting Rust Hadoop DFS Cluster"
echo "===================================="

# Certificates for mutual TLS inside the cluster
bash "$(dirname "$0")/test_scripts/generate_certs.sh"

# The S3 gateway encrypts every object and needs a master key; a new one is
# generated unless SSE_MASTER_KEY is set. Keep it to read the data after a restart.
source "$(dirname "$0")/test_scripts/lib/sse.sh"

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
echo "Available commands:"
echo "  - Upload file:   docker cp file.txt dfs-master1-shard1:/tmp/file.txt && docker exec dfs-master1-shard1 /app/dfs_cli --config-servers config-server:50050 put /tmp/file.txt /file.txt"
echo "  - List files:    docker exec dfs-master1-shard1 /app/dfs_cli --config-servers config-server:50050 ls"
echo "  - Download file: docker exec dfs-master1-shard1 /app/dfs_cli --config-servers config-server:50050 get /file.txt /tmp/downloaded.txt"
echo "  - Run chaos test: ./chaos_test.sh"
echo "  - Stop cluster:  docker compose down"
echo "  - View logs:     docker compose logs -f [service_name]"
