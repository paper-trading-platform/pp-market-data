# syntax=docker/dockerfile:1
#
# The ingestion service as an image: a static binary on a small Alpine base, run as a non-root
# user. No secrets are baked in; the configuration comes from the environment at run time (see
# the README). Build it from this folder:  docker build -t pp/ingestion:dev .

ARG GO_VERSION=1.27

FROM golang:${GO_VERSION} AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/ingestion ./cmd/ingestion

FROM alpine:3.21
# ca-certificates: an S3 endpoint over TLS. A fixed uid and gid, so that a volume can be given to them.
RUN apk add --no-cache ca-certificates \
 && addgroup -g 10001 -S app \
 && adduser -u 10001 -S -G app -H -s /sbin/nologin app
COPY --from=build /out/ingestion /usr/local/bin/ingestion
USER 10001:10001

# Inside a container the APIs must listen on all interfaces. The control API needs an admin
# access token (E2.7), and port 8081 should still go to nothing but the internal network. 9101 serves /healthz and /metrics.
ENV CONTROL_LISTEN_ADDR=0.0.0.0:8081 \
    METRICS_LISTEN_ADDR=0.0.0.0:9101
EXPOSE 8081 9101

# The binary asks its own /healthz (the exit code is the answer).
HEALTHCHECK --interval=10s --timeout=5s --start-period=10s --retries=3 \
  CMD ["ingestion", "healthcheck"]

ENTRYPOINT ["ingestion"]
