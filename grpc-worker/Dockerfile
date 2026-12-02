# Build context is the repository root:
#   docker build -f grpc-worker/Dockerfile -t asrlab/worker:dev .
FROM golang:1.26.3 AS builder

WORKDIR /src

ENV CGO_ENABLED=0 \
    GOOS=linux \
    GOTOOLCHAIN=local

COPY go.mod go.sum ./
COPY proto ./proto
COPY grpc-worker ./grpc-worker

RUN go build -trimpath -ldflags="-s -w" -o /out/worker ./grpc-worker

# Runtime image: busybox:1.36 is already present locally, so no base-image pull.
FROM busybox:1.36

COPY --from=builder /out/worker /worker

EXPOSE 50051 8080

ENTRYPOINT ["/worker"]
