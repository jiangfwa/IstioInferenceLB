#!/usr/bin/env bash
# Build the two POC images and load them into the kind cluster.
#
# `docker build` is not usable in this environment: buildx wants to write
# ~/.docker/buildx/activity and the file sandbox denies $HOME writes. So the
# binary is cross-compiled on the host, then baked into a local busybox image
# with `docker commit`.
#
# usage: scripts/build-images.sh [worker|epp|all]
set -euo pipefail

cd "$(dirname "$0")/.."
source ./env.sh

WHAT="${1:-all}"
mkdir -p build

build_one() {
  local name="$1" pkg="$2" entry="$3" ports="$4" expose="$5"

  echo "==> go build $name"
  GOOS=linux GOARCH=arm64 CGO_ENABLED=0 \
    go build -trimpath -ldflags "-s -w" -o "build/$name" "./$pkg"

  echo "==> docker image asrlab/$name:dev"
  local cid
  cid=$(docker create busybox:1.36 sh)
  # shellcheck disable=SC2064
  trap "docker rm -f $cid >/dev/null 2>&1 || true" RETURN
  docker cp "build/$name" "$cid:/$entry" >/dev/null
  docker commit \
    --change "ENTRYPOINT [\"/$entry\"]" \
    --change "EXPOSE $ports" \
    "$cid" "asrlab/$name:dev" >/dev/null
  docker rm -f "$cid" >/dev/null

  echo "==> load into kind"
  ./scripts/kindload.sh "asrlab/$name:dev" | tail -1
}

case "$WHAT" in
  worker) build_one worker grpc-worker worker "50051 8080" "50051 8080" ;;
  epp)    build_one epp    epp          epp    "9002 9090"   "9002 9090" ;;
  all)
    build_one worker grpc-worker worker "50051 8080" "50051 8080"
    build_one epp    epp          epp    "9002 9090"   "9002 9090"
    ;;
  *) echo "usage: $0 [worker|epp|all]" >&2; exit 2 ;;
esac

echo "done. restart with: kubectl -n asrlab rollout restart deploy/asr-worker deploy/endpoint-picker"
