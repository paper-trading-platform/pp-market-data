# syntax=docker/dockerfile:1
#
# tick-writer as an image: a static binary on a small Alpine base, run as a non-root user. No secrets
# are baked in; configuration comes from the environment at run time (see the README).
# Build it from this folder:  docker build -t pp/tick-writer:dev .
# One image, three commands: `run` (the default), `migrate` and `healthcheck`:
#   docker run --rm -e TICKS_DB_URL=... pp/tick-writer:dev migrate

ARG GO_VERSION=1.27

FROM golang:${GO_VERSION} AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
COPY migrations ./migrations
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/tick-writer ./cmd/tick-writer

FROM alpine:3.21
# ca-certificates: TLS to Kafka or the database. A fixed uid and gid, so that a volume can be given to them.
RUN apk add --no-cache ca-certificates && addgroup -g 10001 -S app \
 && adduser -u 10001 -S -G app -H -s /sbin/nologin app
COPY --from=build /out/tick-writer /usr/local/bin/tick-writer
USER 10001:10001

# Inside a container /healthz and /metrics must listen on all interfaces.
ENV METRICS_LISTEN_ADDR=0.0.0.0:9102
EXPOSE 9102

# The binary asks its own /healthz (the exit code is the answer). It only means something for `run`.
HEALTHCHECK --interval=10s --timeout=5s --start-period=15s --retries=3 \
  CMD ["tick-writer", "healthcheck"]

ENTRYPOINT ["tick-writer"]
CMD ["run"]
