# Build context contains the CGO_ENABLED=0 streamer-relay executable.
FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f
COPY streamer-relay /bin/streamer-relay
USER 65532:65532
ENTRYPOINT ["/bin/streamer-relay"]
