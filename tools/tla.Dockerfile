# Build from the repository root. Select a command explicitly for each workload.
FROM golang:1.27.4-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOWORK=off go build -mod=readonly -trimpath -o /out/ ./cmd/tla-index ./cmd/tla-baselines ./cmd/tla-checkpoint ./cmd/archive-api
FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/ /bin/
USER 65532:65532
ENTRYPOINT ["/bin/tla-index"]
