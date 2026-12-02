# The lab is offline and busybox has no Go toolchain, so the EPP binary is
# built on the host and copied in. Build it statically for the cluster arch:
#
#   CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o epp/epp ./epp
#   docker build -f epp/Dockerfile -t asrlab/epp:dev .
#
# (Use GOARCH=amd64 for an amd64 cluster, and pass EPP_BINARY=... if the file
# name differs.) Build context is the repository root, matching the other
# Dockerfiles in this repo.
FROM busybox:1.36

ARG EPP_BINARY=epp/epp
COPY ${EPP_BINARY} /usr/local/bin/epp

# No writable state: EPP only reads the service-account token, talks to the
# Kubernetes API, scrapes workers, and serves gRPC/metrics.
USER 65534:65534

EXPOSE 9002 9090
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
  CMD wget -q -O- http://127.0.0.1:9090/healthz >/dev/null || exit 1

ENTRYPOINT ["/usr/local/bin/epp"]
