FROM golang:1.26.11-trixie AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/api ./cmd/api && \
    CGO_ENABLED=0 go build -trimpath -o /out/worker ./cmd/worker

FROM debian:trixie-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*

FROM runtime AS api
COPY --from=build /out/api /api
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/api"]

FROM runtime AS worker
COPY --from=build /out/worker /worker
USER 65532:65532
ENTRYPOINT ["/worker"]

FROM runtime AS cron
RUN apt-get update && apt-get install -y --no-install-recommends cron util-linux && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/worker /worker
COPY deploy/cron-entrypoint.sh /usr/local/bin/cron-entrypoint
COPY deploy/cron-scan.sh /usr/local/bin/cron-scan
COPY deploy/collection.cron /etc/cron.d/collection
RUN chmod 0755 /usr/local/bin/cron-entrypoint /usr/local/bin/cron-scan && chmod 0644 /etc/cron.d/collection
ENV TZ=UTC
ENTRYPOINT ["/usr/local/bin/cron-entrypoint"]
