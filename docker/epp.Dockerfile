# Offline runtime image for the ASR endpoint picker.
#
# Same reason as docker/worker.Dockerfile: the binary is built on the host, the
# image only wraps it in a local busybox base. For a networked environment use
# epp/Dockerfile instead.
FROM busybox:1.36

COPY build/epp /epp
EXPOSE 9002 9090
ENTRYPOINT ["/epp"]
