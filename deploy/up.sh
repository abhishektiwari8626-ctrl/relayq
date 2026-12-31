#!/usr/bin/env bash
# Brings the running services to the version in .env. Extra arguments go to compose.
set -euo pipefail

# Before the new code starts and while the old code still runs, so a migration must
# never remove what the old code uses.
docker compose "$@" run --rm --no-deps worker-1 migrate

# Stops the old workers with SIGTERM. They finish their jobs or hand them back.
docker compose "$@" up --detach --wait --remove-orphans
