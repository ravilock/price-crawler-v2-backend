FROM golang:1.26.11 AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -o /out/api ./cmd/api && CGO_ENABLED=0 go build -o /out/worker ./cmd/worker
FROM scratch AS api
COPY --from=build /out/api /api
ENTRYPOINT ["/api"]
FROM scratch AS worker
COPY --from=build /out/worker /worker
ENTRYPOINT ["/worker"]
