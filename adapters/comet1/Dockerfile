# Build a static linux/amd64 vote-observer from this module first.
FROM scratch
COPY vote-observer /bin/vote-observer
USER 65532:65532
EXPOSE 8802
ENTRYPOINT ["/bin/vote-observer"]
