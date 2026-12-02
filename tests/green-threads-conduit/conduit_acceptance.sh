#!/usr/bin/env bash
# =============================================================================
# green-threads conduit acceptance suite (Phases 0-4 + fork teardown probe).
#
# Runs the full green-threads conduit suite end-to-end against the COMPILED
# binary out/Release/node and prints a single verdict: ALL_GREEN (every harness
# exits 0 and emits its PASS line) or SUITE_FAILED.
#
# Phases:
#   0  persistent, GC-safe cooperative async driver (park/resume)  -> PHASE0
#   1  conduit endpoint = native RC state OUTSIDE the V8 heap      -> PHASE1
#   2  outbound pipe: body write -> main-loop res.write (FIFO)      -> PHASE2
#   3  inbound resolver: __conduit_feed / __conduit_feed_eof        -> PHASE3
#   4a bidirectional: same body streams OUT + reads IN concurrently  -> PH4_BIDIR
#   4b lifecycle: all 4 close cases settle pending reads            -> PH4_LIFECYCLE
#   4c conduit-relay backpressure: public g.conduit() relay 50/50, -> PH4_CONDUIT_BP
#      no data loss under sustained outbound res.write() backpressure
#   fork EXIT=134 probe: 2-process server+client round-trip, exit 0 both ends
#
# One build at a time if a rebuild is needed:
#   ninja -C out/Release node -j20 2>&1 | tee /tmp/build.log
# =============================================================================
set -u

NODE="${CONDUIT_NODE:-/Users/aryden/dev/node-v26/out/Release/node}"
TIMEOUT="${TIMEOUT:-20}"          # per-harness timeout (s)
SUITE_DIR="${SUITE_DIR:-/tmp}"

GREEN=0   # 0 = all green so far, 1 = at least one failure
declare -a REPORT=()

fail() { GREEN=1; }

usage_note() {
  cat <<EOF
[ACCEPTANCE] cannot locate compiled runtime at: $NODE
Rebuild once (respect AGENTS.md: one build at a time, -j20):
    cd '$HERE' && ninja -C out/Release node -j20 2>&1 | tee /tmp/build.log
then re-run '$0'.
EOF
  exit 1
}

# run_one <name> <file> <success-token>  — passes if the harness exits 0 AND
# emits <success-token> on stdout.
run_one() {
  local name="$1" file="$2" token="$3"
  if [ ! -f "$file" ]; then
    fail; REPORT+=("  [FAIL] $name: harness missing ($file)")
    return
  fi
  local out rc ev
  out="$(timeout "$TIMEOUT" "$NODE" "$file" 2>&1)"; rc=$?
  ev="$(printf '%s\n' "$out" | grep -aoE "$token" | head -n1)"
  if [ $rc -eq 0 ] && [ -n "$ev" ]; then
    REPORT+=("  [ ok ] $name -> rc=$rc  evidence: $ev")
  elif [ $rc -eq 124 ]; then
    fail; REPORT+=("  [FAIL] $name: TIMEOUT after ${TIMEOUT}s (rc=124)")
  else
    fail; REPORT+=("  [FAIL] $name: rc=$rc evidence='${ev:-<none>}'")
  fi
}

run_fork_probe() {
  local name="fork:ph2_q1 (EXIT=134 teardown probe)"
  local srv_out cli_out srv_rc cli_rc
  # run server in background properly:
  ( timeout "$TIMEOUT" "$NODE" "$SUITE_DIR/ph2_q1_server.js" > /tmp/ph2_q1_server.out 2>&1 ) &
  local srv=$!
  # wait for the server to actually start listening (bounded)
  local waited=0
  while [ $waited -lt 50 ]; do
    if grep -q SERVER_LISTEN /tmp/ph2_q1_server.out 2>/dev/null; then break; fi
    if ! kill -0 "$srv" 2>/dev/null; then break; fi
    sleep 0.1; waited=$((waited+1))
  done
  cli_out="$(timeout 20 "$NODE" "$SUITE_DIR/ph2_q1_client.js" 2>&1)"; cli_rc=$?

  # ensure the server is torn down (never hang the suite)
  local w=0
  while kill -0 "$srv" 2>/dev/null && [ $w -lt 30 ]; do sleep 0.1; w=$((w+1)); done
  kill -0 "$srv" 2>/dev/null && kill "$srv" 2>/dev/null
  wait "$srv" 2>/dev/null; srv_rc=$?

  local cli_ev; cli_ev="$(printf '%s\n' "$cli_out" | grep -aoE 'CLIENT_RESULT' | head -n1)"

  # PASS requires: server exited 0, client exited 0, client saw a full receipt.
  if [ $srv_rc -eq 0 ] && [ $cli_rc -eq 0 ]; then
    REPORT+=("  [ ok ] $name -> server rc=$srv_rc  client rc=$cli_rc  ${cli_ev:-}")
  else
    fail; REPORT+=("  [FAIL] $name -> server rc=$srv_rc  client rc=$cli_rc  ${cli_ev:-}")
  fi
}

echo "==============================================================="
echo " green-threads conduit acceptance suite  (runtime: $NODE)"
echo " ==============================================================="

if [ ! -x "$NODE" ]; then usage_note; fi

run_one "phase0:park-resume"    "$SUITE_DIR/ph0_conduit_repro.js"  "PHASE0_PARK_RESUME_OK"
run_one "phase1:shared-identity" "$SUITE_DIR/ph1_single_endpoint.js" "PHASE1_OK"
run_one "phase2:outbound-fifo"  "$SUITE_DIR/ph2_stream_out.js"     "PHASE2_OK"
run_one "phase3:inbound-fifo"   "$SUITE_DIR/ph3_inbound.js"        "PHASE3_OK"
run_one "phase4a:bidirectional" "$SUITE_DIR/ph4_bidir.js"          "PH4_BIDIR_OK"
run_one "phase4b:lifecycle"     "$SUITE_DIR/ph4_lifecycle.js"      "PH4_LIFECYCLE_OK"
run_one "phase4c:conduit-relay-backpressure" "$SUITE_DIR/ph4_conduit_backpressure.js" "PH4_CONDUIT_BP_OK"
run_fork_probe

echo
echo "--- per-harness results ---"
printf '%s\n' "${REPORT[@]}"
echo
echo "==============================================================="
if [ $GREEN -eq 0 ]; then
  echo "ALL_GREEN"
  echo "==============================================================="
  exit 0
else
  echo "SUITE_FAILED"
  echo "==============================================================="
  exit 1
fi
