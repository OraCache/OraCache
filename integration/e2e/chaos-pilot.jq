# jq -s --arg revision "$GITHUB_SHA" -f integration/e2e/chaos-pilot.jq samples.jsonl
# A cancelled/missing arm is not a successful 0 ms run. Never count duplicates.
def stats:
  sort | length as $n | ($n / 2 | floor) as $mid |
  {n:$n, max:.[-1], median:(if $n == 0 then null elif $n % 2 == 1 then .[$mid]
                            else (.[$mid-1] + .[$mid]) / 2 end)};
def arm:
  {pass: map(select(.status=="pass"))|length,
   fail: map(select(.status=="fail"))|length,
   incomplete: map(select(.status=="incomplete"))|length,
   required_ms: map(select(.status=="pass").required_ms)|stats,
   wall_ms: map(select(.status=="pass").wall_ms)|stats};

[range(1;11) as $pair | ("baseline","candidate") as $arm |
  [.[] | select(.pair==$pair and .arm==$arm and .revision==$revision)] |
  if length==1 then .[0] else {pair:$pair,arm:$arm,status:"incomplete"} end] |
{revision:$revision, baseline:map(select(.arm=="baseline"))|arm,
 candidate:map(select(.arm=="candidate"))|arm,
 paired_wall_delta_ms:([group_by(.pair)[] | select(all(.status=="pass")) |
   (map(select(.arm=="candidate"))[0].wall_ms - map(select(.arm=="baseline"))[0].wall_ms)] | stats),
 investigate:map(select(.status!="pass") | {pair,arm,status,lanes})}
