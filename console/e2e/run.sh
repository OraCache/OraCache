#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/../.."
root="$(pwd -P)"
project="oracache-console-e2e-$(openssl rand -hex 4)"
export ORACACHE_CP_IMAGE="$project:local"
export ORACACHE_CONSOLE_TOKEN="$(openssl rand -hex 32)"
export ORACACHE_REPLICATION_PORT=0 ORACACHE_CONSOLE_PORT=0
export ORACACHE_DEMO_STORE_BYTES=100663296
export ORACACHE_CONSOLE_WRITE=true ORACACHE_CONSOLE_DOCKER_WRITE=true
compose=(docker compose -p "$project" -f "$root/compose.replication.yaml" -f "$root/compose.console.yaml")
cleanup() {
  # Only this disposable test project owns these dynamic containers.
  docker ps -aq --filter "label=com.docker.compose.project=$project" --filter 'label=io.oracache.console.managed=true' | while read -r container; do
    docker rm -f "$container" >/dev/null
  done
  "${compose[@]}" --profile learner down -v --remove-orphans --rmi local
  docker image rm "$ORACACHE_CP_IMAGE" >/dev/null 2>&1 || true
}
trap cleanup EXIT
# Export only the topology fields needed by tests, not the environment or
# credentials. Compose resolves the actual CP mount and endpoint override.
CONSOLE_TEST_TOPOLOGY="$("${compose[@]}" config --format json | jq -ce '{
  configPath: (.services["cp-api"].volumes | map(select(.target == "/replication-config.json")) | if length == 1 then .[0].source else error("expected one CP topology mount") end),
  endpoints: (.services["oracache-console"].environment.CONSOLE_REGIONS | fromjson | map({id, point} | with_entries(select(.value != null)))),
  storageFlags: [.services[] | select((.entrypoint // []) | (type == "array" and index("/storage-node") != null)) | .entrypoint | map(select(test("^--(region|replication-target-region|replication-source-region)=")))]
}')"
export CONSOLE_TEST_TOPOLOGY
# Browser-only regression fixtures use the host bundle; the Docker image's
# internal build does not provide console/dist to Playwright on the host.
npm --prefix "$root/console" run build
"${compose[@]}" up -d --build
export ORACACHE_CONSOLE_GRAFANA="http://$("${compose[@]}" port grafana 3000)"
"${compose[@]}" up -d --no-deps --no-build oracache-console
export CONSOLE_TEST_URL="http://$("${compose[@]}" port oracache-console 4080)"
export CONSOLE_TEST_PROJECT="$project"
for attempt in $(seq 65); do
  if curl -fsS --max-time 2 "$CONSOLE_TEST_URL/api/v1/snapshot" |
    jq -e '.control == "connected" and .docker == "connected" and .monitoring == "connected" and .grafana == "connected"' >/dev/null &&
    curl -fsS --max-time 2 "$CONSOLE_TEST_URL/grpcui/region-a/" >/dev/null; then
    npm --prefix "$root/console" run e2e
    exit
  fi
  sleep 1
done
"${compose[@]}" logs --tail=30 oracache-console oracache-docker-provisioner
exit 1
