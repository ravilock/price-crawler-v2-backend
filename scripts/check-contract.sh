#!/usr/bin/env bash
set -euo pipefail

backend_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
generated_dir=$(mktemp -d)
trap 'rm -rf -- "$generated_dir"' EXIT
cd "$backend_dir"
go tool swag init -g cmd/api/main.go --parseInternal --output "$generated_dir" --outputTypes json
diff -u docs/swagger.json "$generated_dir/swagger.json"
"${SWAGGER_BIN:-swagger}" validate docs/swagger.json
