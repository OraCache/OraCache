#!/usr/bin/env bash
# Called via make test-chaos. A fresh Go process per project avoids shared Ryuk cleanup.
set -euo pipefail
cd "$(dirname "$0")/../.."
catalog=$(GOWORK=off go -C integration/e2e run ./cmd/chaos-catalog)
pr=()
full=()
wan=()
while read -r name group; do
  full+=("$name")
  if [[ $group == pr ]]; then pr+=("$name"); fi
  case "$name" in
    TestChaosIndependentSlaveRecovery|TestChaosOutboxOverflowRecovery) wan+=("$name") ;;
  esac
done <<< "$catalog"
if [[ ${#pr[@]} == 0 ]]; then echo "Missing @pr scenarios" >&2; exit 2; fi

suite=${CHAOS_SUITE:-pr}
export ORACACHE_CHAOS_WAN=0
case "$suite" in
  pr) tests=("${pr[@]}") ;;
  full) tests=("${full[@]}") ;;
  wan)
    if [[ ${#wan[@]} != 2 ]]; then echo "Missing WAN scenarios in catalog" >&2; exit 2; fi
    if [[ ${ORACACHE_CHAOS_REGIONS:-3} != 3 ]]; then echo "WAN suite requires exactly 3 regions" >&2; exit 2; fi
    export ORACACHE_CHAOS_WAN=1 ORACACHE_CHAOS_REGIONS=3
    tests=("${wan[@]}")
    ;;
  *) echo "CHAOS_SUITE must be pr, full or wan" >&2; exit 2 ;;
esac
if [[ -n "${CHAOS_SCENARIO:-}" ]]; then
  candidates=("${full[@]}")
  if [[ $suite == wan ]]; then candidates=("${wan[@]}"); fi
  tests=()
  for name in "${candidates[@]}"; do
    if [[ $name == "$CHAOS_SCENARIO" ]]; then tests=("$name"); break; fi
  done
  if [[ ${#tests[@]} != 1 ]]; then
    printf 'CHAOS_SCENARIO must be one of: %s\n' "${candidates[*]}" >&2
    exit 2
  fi
  if [[ $suite != wan ]]; then suite=single; fi
fi

if [[ ${1:-} == --list ]]; then
  printf '%s\n' "${tests[@]}"
  exit 0
fi
: "${GOTESTSUM:?use make test-chaos}"

mkdir -p .reports/chaos
out=$(mktemp -d "$PWD/.reports/chaos/run.XXXXXXXX")
echo "Chaos reports: $out"
revision=${ORACACHE_CHAOS_REVISION:-unknown}
dirty=true
if [[ $(git rev-parse --show-toplevel 2>/dev/null || :) == "$(pwd -P)" ]]; then
  revision=$(git rev-parse HEAD)
  changes=$(git status --porcelain --untracked-files=normal)
  if [[ -z "$changes" ]]; then dirty=false; fi
fi
started=$(date -u '+%Y-%m-%dT%H:%M:%SZ')
source=prebuilt
image_id=
prepare() {
  timeout 240 make --no-print-directory "$GOTESTSUM" || return 1
  if [[ -z "${ORACACHE_CP_IMAGE:-}" ]]; then
    source=local-build
    export ORACACHE_CP_IMAGE="oracache-chaos:${out##*/}"
    timeout 600 docker build -f Dockerfile.cp -t "$ORACACHE_CP_IMAGE" . || return 1
    trap 'timeout 60 docker image rm "$ORACACHE_CP_IMAGE" >>"$out/setup.log" 2>&1 || exit 1' EXIT
  fi
  image_id=$(timeout 30 docker image inspect --format '{{.Id}}' -- "$ORACACHE_CP_IMAGE") || return 1
  [[ -n $image_id ]]
}

setup=ready
if ! prepare >"$out/setup.log" 2>&1; then
  setup=incomplete
  cat "$out/setup.log" >&2
fi
jq -n --arg revision "$revision" --arg suite "$suite" --arg setup "$setup" \
  --arg image "${ORACACHE_CP_IMAGE:-}" --arg digest "$image_id" --arg source "$source" \
  --arg started "$started" --arg regions "${ORACACHE_CHAOS_REGIONS:-3}" --arg go "$(go version)" --arg gotestsum "${GOTESTSUM##*/}" \
  --argjson dirty "$dirty" --argjson setup_s "$SECONDS" --args \
  '{revision:$revision,worktree_dirty:$dirty,started_at:$started,go:$go,gotestsum:$gotestsum,
    suite:$suite,requested_regions:$regions,setup:$setup,setup_s:$setup_s,go_timeout_s:360,wall_timeout_s:480,
    image:$image,image_id:$digest,image_source:$source,scenarios:$ARGS.positional}' \
  "${tests[@]}" >"$out/run.json"

# A successful go test exit alone includes skipped or missing tests.
result=0
for name in "${tests[@]}"; do
  dir="$out/$name"
  mkdir "$dir"
  start=$SECONDS
  status=incomplete
  verified=false
  if [[ $setup == ready ]]; then
    echo "=== $name"
    rc=0
    (
      cd integration/e2e
      export ORACACHE_CHAOS_REPORT="$dir/report.json" GOWORK=off
      timeout -k 15 480 "$GOTESTSUM" --format testname --jsonfile "$dir/events.jsonl" \
        --junitfile "$dir/junit.xml" -- -tags=e2e,chaos -count=1 -timeout=6m -run "^$name\$" .
    ) >"$dir/go.log" 2>&1 || rc=$?
    cat "$dir/go.log"
    if [[ -s $dir/report.json ]] && jq -e --arg test "$name" '
      .schema_version == 1 and .scenario == $test and (.phases|type == "array") and
      (.measurements|type == "object")' "$dir/report.json" >/dev/null; then
      if jq -e 'any(.phases[]; .name=="cleanup_verified")' "$dir/report.json" >/dev/null; then
        verified=true
      else
        echo "Project cleanup not verified: $name" | tee -a "$dir/go.log" >&2
      fi
      if [[ $verified == true && $rc == 0 && -s $dir/junit.xml && -s $dir/events.jsonl ]] &&
        jq -se --arg test "$name" 'any(.[]; .Test == $test and .Action == "pass") and
          all(.[]; .Action != "skip")' "$dir/events.jsonl" >/dev/null &&
        jq -e --arg digest "$image_id" --arg suite "$suite" '
          .status == "pass" and .measurements.image_id == $digest and
          ($suite != "wan" or any(.phases[]; .name == "wan_baseline_verified")) and
          all((.setup_ms,.scenario_ms,.cleanup_ms); type == "number" and . >= 0)' "$dir/report.json" >/dev/null; then
        status=pass
      elif [[ $rc != 0 ]] && jq -e '.status == "fail"' "$dir/report.json" >/dev/null; then
        status=fail
      fi
    fi
  else
    echo "Setup failed; see ../setup.log." >"$dir/go.log"
  fi
  # Preserve incomplete raw output; never upload an empty suite as a green test.
  if [[ $status == incomplete ]]; then
    if [[ -f $dir/report.json ]]; then mv "$dir/report.json" "$dir/report.partial"; fi
    jq -n --arg name "$name" '{scenario:$name,status:"incomplete",details:"See go.log and setup.log"}' \
      >"$dir/report.json"
    if [[ -f $dir/junit.xml ]]; then mv "$dir/junit.xml" "$dir/junit.partial"; fi
  fi
  if [[ ! -s $dir/junit.xml ]]; then
    cat >"$dir/junit.xml" <<XML
<testsuite name="chaos" tests="1" failures="1"><testcase name="$name">
<failure message="$status: see go.log and setup.log"/></testcase></testsuite>
XML
  fi
  if [[ $status != pass ]]; then result=1; fi
  # A Go failure before readiness is an incomplete experiment, not evidence about the cache.
  jq -c --arg status "$status" --argjson cleanup_verified "$verified" --argjson elapsed "$((SECONDS-start))" \
    '{scenario,status:(if $status=="fail" and .setup_ms==null then "incomplete" else $status end),
      wall_s:$elapsed,setup_ms,scenario_ms,cleanup_ms,cleanup_verified:$cleanup_verified}' \
    "$dir/report.json" >>"$out/summary.jsonl"
done

{
  printf '### OraCache chaos: %s\n\n' "$suite"
  echo '| Case | Result | Setup (ms) | Test (ms) | Cleanup (ms) | Wall (s) |'
  echo '| --- | --- | ---: | ---: | ---: | ---: |'
  jq -r '[.scenario,.status,(.setup_ms // "-"),(.scenario_ms // "-"),(.cleanup_ms // "-"),.wall_s]
    | map(tostring) | "| " + join(" | ") + " |"' "$out/summary.jsonl"
} >"$out/summary.md"
cat "$out/summary.md"
if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then cat "$out/summary.md" >>"$GITHUB_STEP_SUMMARY"; fi
exit "$result"
