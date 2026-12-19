# Default context is the full Streamer checkout. For the prebuilt target,
# pass a minimal directory containing the CGO-disabled Linux executable.
FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f AS runtime
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/bin/streamer-portal"]
CMD ["-listen", ":8080", "-demo"]

FROM runtime AS prebuilt
COPY --chmod=0555 streamer-portal /bin/streamer-portal

FROM golang:1.27.4 AS builder
WORKDIR /src
COPY go.mod go.sum ./
COPY apps/ibc/*.go ./apps/ibc/
COPY apps/ibc/native/*.go ./apps/ibc/native/
WORKDIR /src/apps/ibc/relay
COPY apps/ibc/relay/go.mod apps/ibc/relay/go.sum ./
COPY apps/ibc/relay/*.go ./
COPY apps/ibc/relay/light/*.go ./light/
COPY apps/ibc/relay/proof/*.go ./proof/
COPY apps/ibc/relay/tx/*.go ./tx/
COPY apps/ibc/relay/cmd/streamer-portal/*.go ./cmd/streamer-portal/
COPY apps/ibc/relay/cmd/streamer-portal/web ./cmd/streamer-portal/web
RUN CGO_ENABLED=0 GOWORK=off go build -mod=readonly -trimpath -o /out/streamer-portal ./cmd/streamer-portal

FROM runtime AS portal
COPY --from=builder /out/streamer-portal /bin/streamer-portal
