#!/usr/bin/env bash
# One manually requested pair on one ephemeral GitHub runner. Images are shared;
# checkouts, .tools, reports and Testcontainers projects are not.
set -euo pipefail
case "${1:-}" in [1-9]|10) pair=$1 ;; *) echo 'Expected pair number 1..10' >&2; exit 2 ;; esac
: "${RUNNER_TEMP:?run via workflow_dispatch}" "${ORACACHE_CP_IMAGE:?}" "${ORACACHE_GATEWAY_IMAGE:?}"
out=$PWD/.reports/pilot/$pair
scratch=$(mktemp -d "$RUNNER_TEMP/oracache-pair.XXXXXXXX")
revision=$(git rev-parse HEAD)
mkdir -p "$out"
docker image inspect --format '{{.Id}}' -- "$ORACACHE_CP_IMAGE" "$ORACACHE_GATEWAY_IMAGE" >"$out/images.txt"

lane() {
  local name=$1 rc=0 status=pass
  cd "$scratch/$arm-$name"
  case $name in
    unit) timeout -k 15 2400 bash -ec '
      make generate
      git diff --exit-code -- gen
      test -z "$(git ls-files --others --exclude-standard gen)"
      make test
      make vet' || rc=$? ;;
    e2e) timeout -k 15 2400 make test-e2e || rc=$? ;;
    chaos) timeout -k 15 2400 make test-chaos CHAOS_SUITE=pr || rc=$? ;;
  esac
  if [[ $rc != 0 ]]; then status=fail; fi
  if [[ ! -d .reports || $rc == 124 || $rc == 137 ]] ||
    grep -q '"status":"incomplete"' .reports/chaos/*/summary.jsonl 2>/dev/null; then
    status=incomplete
  fi
  jq -n --arg name "$name" --arg status "$status" --argjson rc "$rc" --argjson start "$start" \
    '{name:$name,status:$status,exit_code:$rc,elapsed_ms:((now*1000|floor)-$start)}' >"$dest/$name.json"
  if [[ -d .reports ]]; then mv .reports "$dest/$name"; fi
}

arms=(baseline candidate)
if (( pair % 2 == 0 )); then arms=(candidate baseline); fi
result=0
for arm in "${arms[@]}"; do
  dest=$out/$arm
  mkdir "$dest"
  lanes=(unit e2e)
  if [[ $arm == candidate ]]; then lanes+=(chaos); fi
  for name in "${lanes[@]}"; do
    git clone -q --no-checkout . "$scratch/$arm-$name"
    git -C "$scratch/$arm-$name" checkout --quiet --detach "$revision"
  done
  pids=()
  start=$(jq -n 'now*1000|floor')
  for name in "${lanes[@]}"; do
    lane "$name" >"$dest/$name.log" 2>&1 &
    pids+=("$!")
  done
  for pid in "${pids[@]}"; do wait "$pid" || result=1; done
  jq -sc --arg arm "$arm" --arg revision "$revision" --argjson pair "$pair" --argjson count "${#lanes[@]}" '
    {pair:$pair,arm:$arm,revision:$revision,lanes:.,required_ms:(map(select(.name!="chaos").elapsed_ms)|max),
     wall_ms:(map(.elapsed_ms)|max),status:(if length!=$count or any(.status=="incomplete") then "incomplete"
     elif any(.status=="fail") then "fail" else "pass" end)}' "$dest"/*.json | tee -a "$out/sample.jsonl"
done
jq -se 'length == 2 and all(.status=="pass")' "$out/sample.jsonl" >/dev/null || result=1
exit "$result"
