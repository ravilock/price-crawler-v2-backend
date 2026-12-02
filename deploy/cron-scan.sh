#!/usr/bin/env bash
set -euo pipefail
source /run/worker-env
exec /worker "$@"
