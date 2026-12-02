#!/usr/bin/env bash
set -euo pipefail

umask 022
: > /run/worker-env
for name in MONGO_URI MONGO_APP_USERNAME MONGO_APP_PASSWORD_FILE RABBITMQ_HOST RABBITMQ_USERNAME RABBITMQ_PASSWORD_FILE WORKER_CONCURRENCY; do
  if [[ -v $name ]]; then
    printf 'export %s=%q\n' "$name" "${!name}" >> /run/worker-env
  fi
done
exec cron -f
