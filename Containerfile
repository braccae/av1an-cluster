# syntax=docker/dockerfile:1

FROM docker.io/library/golang:1.26-bookworm AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/av1an-cluster ./cmd/av1an-cluster

# Runtime image with av1an, SVT-AV1, ffmpeg, ffprobe, and mkvtoolnix preinstalled.
FROM docker.io/masterofzen/av1an:latest
LABEL org.opencontainers.image.source="https://github.com/braccae/av1an-cluster" \
      org.opencontainers.image.description="Distributed AV1/Opus media transcoding orchestrator and worker"

COPY --from=builder /out/av1an-cluster /usr/local/bin/av1an-cluster
COPY config.example.json /etc/av1an-cluster/config.example.json

RUN mkdir -p /var/lib/av1an-cluster/staging /var/tmp/av1an-cluster/scratch

EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/av1an-cluster"]
CMD ["server"]
