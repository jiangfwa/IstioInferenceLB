# Offline runtime image for the mock ASR worker.
#
# The repo has no access to a container registry for base images, so the binary is
# cross-built on the host (`make build`) and only copied into a local busybox base.
# For a networked environment use grpc-worker/Dockerfile instead.
FROM busybox:1.36

COPY build/worker /worker
EXPOSE 50051 8080
ENTRYPOINT ["/worker"]
