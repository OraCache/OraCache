# The suite consumes Gherkin scenario IDs directly, not a second hand-written list.
# Supported subset: one Feature, tagged scenarios, exactly one Given/When/Then each.
function complain(message) {
  printf "%s:%d: %s\n", FILENAME, FNR, message > "/dev/stderr"
  invalid = 1
}
function finalize() {
  if (scenario == "") return
  if (steps != 3) complain("missing Given/When/Then step in " scenario)
  print scenario, group
  scenario = ""
}
$1 == "Feature:" { features++; next }
$1 ~ /^@TestChaos[A-Za-z0-9]+$/ {
  finalize()
  if (pending != "" || NF > 2 || (NF == 2 && $2 != "@pr")) complain("invalid scenario tag")
  pending = substr($1, 2)
  group = NF == 2 ? "pr" : "full"
  if (seen[pending]++) complain("duplicate tag " pending)
  cases++
  next
}
$1 == "Scenario:" {
  if (pending == "" || scenario != "" || NF < 2) complain("Scenario needs a unique @TestChaos tag")
  scenario = pending
  pending = ""
  steps = 0
  next
}
$1 == "Given" || $1 == "When" || $1 == "Then" {
  if (scenario == "" || NF < 2 || $1 != (steps == 0 ? "Given" : (steps == 1 ? "When" : "Then")) || steps >= 3)
    complain("expected steps ordered Given, When, Then")
  steps++
  next
}
NF && $1 !~ /^#/ { complain("unsupported Gherkin line") }
END {
  finalize()
  if (features != 1 || cases == 0 || pending != "") complain("missing Feature or Scenario")
  if (invalid) exit 2
}
