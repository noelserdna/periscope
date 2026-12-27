#!/bin/bash
# Re-introduces, one at a time, the historical defects of periscope in a copy of the
# sources and checks that the test battery catches each one. Usage: tests/mutants.sh.
set -u
SRC="$(cd "$(dirname "$0")/.." && pwd)"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/gl-mutants.XXXXXX")"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$SRC/target/mutants}"
fail=0
mutate() { # name, file, python-old, python-new, test
  local name="$1" file="$2" old="$3" new="$4" test="$5"
  rm -rf "$WORK/m" && mkdir -p "$WORK/m" && cp -R "$SRC/src" "$SRC/tests" "$SRC/Cargo.toml" "$SRC/Cargo.lock" "$SRC/rust-toolchain.toml" "$WORK/m/"
  python3 - "$WORK/m/$file" "$old" "$new" <<'EOF' || { echo "$name: patch did not apply"; exit 1; }
import sys
p, old, new = sys.argv[1:]
s = open(p).read()
assert old in s, "pattern not found"
open(p, "w").write(s.replace(old, new, 1))
EOF
  if (cd "$WORK/m" && cargo test --release --test e2e "$test" >"$WORK/$name.log" 2>&1); then
    echo "MUTANT SURVIVED: $name (test $test passed)"; fail=1
  elif grep -q '^test result: FAILED' "$WORK/$name.log"; then
    echo "caught: $name by $test ($(grep -c 'panicked' "$WORK/$name.log") panics)"
  else
    # a build error or a missing cargo is not a caught mutant
    echo "MUTANT NOT RUN: $name (no test result, see $WORK/$name.log)"; fail=1
  fi
}
mutate genesis_epoch src/index.rs 'ix.ledger = Ledger { epoch: 1, ..Default::default() };' 'ix.ledger = Ledger { epoch: 0, ..Default::default() };' epoch_rules_of_the_gateway
mutate epoch_change src/index.rs 'ledger.round = r["round_in_epoch"].as_u64().unwrap_or(ledger.round);' 'ledger.round = r["round_in_epoch"].as_u64().unwrap_or(ledger.round);
            if let Some(e) = tx["receipt"]["next_epoch"]["epoch"].as_u64() { ledger.epoch = e; ledger.round = 0; }' epoch_rules_of_the_gateway
mutate element_name src/decode.rs 'm.remove("element_name");' '' named_type_lists_equal_public_gateway
mutate or_filter src/api.rs 'self.emitters.as_ref().is_none_or(|f| f.is_subset(&i.emitters))' 'self.emitters.as_ref().is_none_or(|f| !f.is_disjoint(&i.emitters))' filters_are_and
mutate nagle src/main.rs '    set_nodelay(&listener);' '' latency_contract_large_responses
rm -rf "$WORK"
exit $fail
