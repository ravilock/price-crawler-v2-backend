# Price Crawler backend scaffold

Requires Go 1.26.11. The API and worker are placeholders in one module; `internal/` is reserved for shared private packages.

```sh
go build ./cmd/api ./cmd/worker
go vet ./...
docker build --target api -t price-crawler-api-scaffold .
docker build --target worker -t price-crawler-worker-scaffold .
```

The commands do not yet provide HTTP routes, persistence, authentication, scheduling or crawling.

Shared database setup and cross-repository instructions are maintained in the [coordination repository](https://github.com/ravilock/price-crawler-spec-v2). Pull requests run formatting, vet and build checks; remote workflow results are available in this repository's GitHub Actions once published. OpenAPI validation is deferred until an API contract exists.
