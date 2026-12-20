# The reader's local PostgreSQL peer mapping expects Alpine's daemon (UID 2).
FROM alpine:3.24
COPY archive-api archive-worker /usr/local/bin/
USER 2
ENTRYPOINT ["archive-api"]
