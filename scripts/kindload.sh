#!/usr/bin/env bash
# Load a locally built docker image into every node of the current kind cluster.
#
# Why not `kind load docker-image`: it imports with `--all-platforms`, which fails
# for Docker Desktop images whose manifest list references blobs that were pulled
# through a mirror registry ("content digest ... not found"). Plain `ctr images
# import` handles those fine.
#
# usage: scripts/kindload.sh asrlab/worker:dev
set -euo pipefail

IMAGE="${1:?usage: kindload.sh <image:tag>}"
TAR="/tmp/kindload-$(echo "$IMAGE" | tr '/:' '__').tar"

docker save "$IMAGE" -o "$TAR"
echo "saved $IMAGE -> $TAR ($(du -h "$TAR" | cut -f1))"

for node in $(kubectl get nodes -o name | sed 's|node/||'); do
  echo "--> $node"
  docker exec -i "$node" ctr --namespace=k8s.io images import - < "$TAR" | tail -1
done
echo "done."
