#!/usr/bin/env bash
# =============================================================================
# green-threads conduit acceptance suite (Phases 0-4).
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
#
# One build at a time if a rebuild is needed:
#   ninja -C out/Release node -j20 2>&1 | tee /tmp/build.log
# =============================================================================
set -u

NODE="${CONDUIT_NODE:-/Users/aryden/dev/node-v26/out/Release/node}"
TIMEOUT="${TIMEOUT:-20}"          # per-harness timeout (s)
# Harnesses live next to this script; the old /tmp default made the bare
# `./conduit_acceptance.sh` invocation from the README fail with "harness
# missing" unless every harness had been manually copied to /tmp first.
SUITE_DIR="${SUITE_DIR:-$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)}"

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
    local safename ev_file
    safename="$(printf '%s' "$name" | tr ':/ ' '___')"
    ev_file="/tmp/gt_suite_fail_${safename}.log"
    printf '%s\n' "$out" > "$ev_file"
    fail; REPORT+=("  [FAIL] $name: TIMEOUT after ${TIMEOUT}s (rc=124) full-output: $ev_file")
  else
    # X7.5: preserve the FULL harness output (stdout+stderr) on failure --
    # a discarded stderr lost the libc++abi "uncaught exception of type X"
    # message that names the aborting exception (X7.5 finding).
    local safename ev_file
    safename="$(printf '%s' "$name" | tr ':/ ' '___')"
    ev_file="/tmp/gt_suite_fail_${safename}.log"
    printf '%s\n' "$out" > "$ev_file"
    fail; REPORT+=("  [FAIL] $name: rc=$rc evidence='${ev:-<none>}' full-output: $ev_file")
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
run_one "proxy:4-embodies-parallel-backpressure" "$SUITE_DIR/gt_parallel_proxy.js" "GT_PARALLEL_PROXY_OK"
run_one "cyclic:cyclic-arg-snapshot" "$SUITE_DIR/gt_cyclic_arg.js" "GT_CYCLIC_ARG_OK"
# RPC bridge gate: require()-ing bodies run GREEN BY DEFAULT (Batch 6 flip --
# the opt-in hatch is removed), so the gate always runs and emits its OK token
# (no skip path remains).
run_one "rpc:green-require-bridge" "$SUITE_DIR/gt_green_require_bridge.js" "GT_GREEN_REQUIRE_BRIDGE_OK"
# Conduit -> one-shot interference regression (Batch 1 wedge fix). Runs in the
# shipping configuration (Batch 6 flip: green routing is the default; no
# opt-in env exists). A wedged pump hangs the drive and the gate's
# watchdog exits 3 with the FAIL token, so run_one fails on regression.
run_one "interference:conduit-oneshot-wedge" "$SUITE_DIR/gt_conduit_interference.js" "GT_CONDUIT_INTERFERENCE_OK"
# Batch 2: persistent drive off the main thread (global drive worker). Exercises
# every cross-thread seam: settle handoff (GreenIR -> main rebuild), Error recon,
# arm-cb -> worker wake, close/abort cancellation of parked reads (lock-free
# atomics), concurrent sets, spawnDrive multi-body, depth probe.
run_one "worker:drive-off-main" "$SUITE_DIR/gt_conduit_worker_drive.js" "GT_CONDUIT_WORKER_DRIVE_OK"
# Batch 3: require() inside conduit bodies -- detached-mode RPC service on the
# main loop (no pump exists for __drive_persist bodies), stream round-trips
# through the endpoint, resume-time RPC, and the pump+main service
# coexistence case (one-shot RPC while a conduit set is live). Batch 6 flip:
# the ONE-SHOT body runs green by default (no opt-in env needed or set).
run_one "conduit-require:detached-rpc" "$SUITE_DIR/gt_conduit_require.js" "GT_CONDUIT_REQUIRE_OK"
# Batch 4: green promise-result bridge -- one-shot drive shapes (P1: T1/T2/T3/
# T4/T5/T6/T7) AND persist/conduit shapes (P2: T3 bridge+feed interleave with
# the §3.7 per-pass drain order, T3b mid-flight channel close, T4p
# Promise.all, T5p GC pressure). Batch 6 flip: the harness's bodies run green
# by default (no opt-in env, no skip guard) -- suite grows to 14 harnesses.
run_one "promise:green-bridge" "$SUITE_DIR/gt_green_promise_bridge.js" "GT_GREEN_PROMISE_BRIDGE_OK"
# Batch 5a: green object bridge -- construct dispatch (new events.EventEmitter()
# -> live instance registry + green proxy), kInstanceCall method dispatch,
# handler markers (green fns as RPC args -> emb wrappers -> green-calls queue
# -> handler delivery in BOTH drain loops), serialize_error honesty, dead-id
# drops, proxy identity/chainability, and the persist/conduit pass-drain shape.
# Batch 6 flip: the harness's bodies run green by default (no opt-in env, no
# skip guard) -- suite grows to 15 harnesses.
run_one "object-bridge:construct+proxies+events" "$SUITE_DIR/gt_green_object_bridge.js" "GT_GREEN_OBJECT_BRIDGE_OK"
# Batch 5b: green live objects -- duck-typed LIVE detection on RPC method
# results (fs.createReadStream factories -> live stream proxies with the full
# captured method surface), callbacks-as-args (zlib.gzip(buf, cb) green-cb
# marshaling, err+result + faithful Error rejection), nested instances inside
# event payloads, instance-cache identity across deliveries, and explicit
# pause/resume backpressure across a pause window. Batch 6 flip: the harness's
# bodies run green by default (no opt-in env, no skip guard) -- suite grows to
# 16 harnesses.
run_one "live-objects:factories+callbacks+backpressure" "$SUITE_DIR/gt_green_live_objects.js" "GT_GREEN_LIVE_OBJECTS_OK"
# Batch 5d: safety hardening -- the residual dangling-gt wake window (R9: a
# kHandler publish while the drive is ACTIVE after a sibling body settled must
# never wake a freed/settled descriptor -- dead-handler-id void-free at source
# + inbox retire fence + wake-intent drain), the guarded tick drain (R10: a
# throwing process.nextTick callback escaping runNextTicks is captured +
# reported + cleared, the drive survives), the settle-capture one-way
# unsubscribes (late emits neither publish nor wake; the wrapper stays
# attached -- listenerCount 1), and the FinalizationRegistry close hook (late
# 'close'/'data' emits harmless post-retire AND post-drive). The bodies carry
# no bridged requires -- live emb objects ride as spawn args resolved via
# __rpcLive (Batch 6 flip: green is the default for every async body; no
# opt-in env exists) -- suite grows to 17 harnesses.
run_one "hardening:r9-r10-unsub-close-hook" "$SUITE_DIR/gt_green_hardening.js" "GT_GREEN_HARDENING_OK"

# Spawn-arg shape: the isConduitOptions Array.isArray trap guard (a trailing
# ARRAY stays POSITIONAL one-shot; a trailing plain object is the conduit
# handle {promise, channel, port}) + the spawnAll value contract (sync bodies
# resolve to VALUES, not Promise rows). Suite grows to 18 harnesses.
run_one "spawn-arg-shape:array-vs-conduit+spawnall-values" "$SUITE_DIR/gt_spawn_arg_shape.js" "GT_SPAWN_ARG_SHAPE_OK"

# Settle-boundary Error fidelity: a green-side thrown Error crosses the
# one-shot settle boundary with its exact class + name + message (the copy
# site rebuilds via ReconstructError -- the persist path's faithful pattern --
# instead of the structural copy that dropped the non-enumerable fields into
# {}); non-Error reasons (plain objects/strings) keep crossing structurally;
# resolve VALUES (BigInt/undefined/null/nested objects) stay exact; and
# interleaved resolve/reject spawn sequences never cross-contaminate rows.
# Suite grows to 19 harnesses.
run_one "settle:error-fidelity" "$SUITE_DIR/gt_settle_fidelity.js" "GT_SETTLE_FIDELITY_OK"

# Second-drive settled-slot wedge regression (campaign item 4): later one-shot
# drives in one process used to wedge when they started from a microtask
# resumption (V8's per-queue re-entrancy guard silently no-oped every other
# checkpoint of the embedding queue while main blocked in the drive's worker
# join -- the settle reaction never ran, the slot never published, the worker
# parked forever). One-shot settle reactions now ride a dedicated hidden
# Context with a private kExplicit MicrotaskQueue (attached at Context::New)
# drained by the pump iteration + the drive-end main-thread drain, with a
# generation gate freeing post-drive-end slots at source. T1 five rounds with
# the round-2 microtask canary, T2 sync-resolved RPC rounds, T3 throw-then-
# clean-drive, T4 multi-slot two-body drive. Suite grows to 20 harnesses.
run_one "settle:second-drive" "$SUITE_DIR/gt_second_drive.js" "GT_SECOND_DRIVE_OK"

# Conduit relay BYTE-EXACT under a throttled client (campaign item 7): a nominal
# N x B stream must land on the wire as EXACTLY N x B under ANY throttling. The
# outbound relay retained a chunk whose res.write() returned false -- but
# write()===false is a backpressure SIGNAL (res already buffered that chunk), so
# retaining it re-landed those bytes on the next 'drain' (over-landing: a
# --limit-rate 1M curl saw +53248 B over nominal while the server wrote exactly N
# chunks). This gate counts RAW wire bytes via curl (never re-reads -> confound-
# free) across fast + 1M + 2M, asserting each is EXACTLY CHUNKS*BYTES and the body
# wrote exactly CHUNKS. Suite grows to 21 harnesses.
run_one "relay:byte-exact" "$SUITE_DIR/gt_relay_exact.js" "GT_RELAY_EXACT_OK"

# Parallel relay UNDER-LANDING byte-exact regression (conduit relay campaign):
# N CONCURRENT throttled clients on one server, each a raw-byte curl oracle.
# conduit()'s stream.pending() was a named function expression whose own name
# binding shadowed the relay-buffer `pending` array, so pending() reported the
# function arity (0) instead of the buffer length. A drain-until-empty pump
# therefore watched only the native queues and closed while chunks retained
# behind res backpressure (__bp) still sat in the JS pending buffer; close()
# dropped them and res.end() ended the wire short. Parallel streams made this
# deterministic (the global outbound drain generation lets one stream's res
# 'drain' re-arm resolve ANOTHER stream's parked writes, blurring that body to
# completion while its own res is throttled). Single-stream runs never hit the
# window -- which is why every single-stream relay gate stayed green. This gate
# runs 6 concurrent --limit-rate 1M curl clients; each file must be EXACTLY
# CHUNKS*BYTES and every body must have written exactly CHUNKS. Suite grows to
# 22 harnesses.
run_one "relay:parallel-byte-exact" "$SUITE_DIR/gt_parallel_relay_exact.js" "GT_PARALLEL_RELAY_EXACT_OK"

# P2 gates (CEO §5 item 9). (9a) module-scope require'd consts referenced from
# a spawn body used to die on a bare "os is not defined" ReferenceError; the
# closure lift now installs an honest named-rejection Proxy pointing at inline
# require, while plain data still lifts exact and realm proofs hold. (9b) the
# green-realm console was a silent no-op stub (V8 bootstrap console has no
# delegate on this isolate); a guard Proxy now throws a descriptive Error
# naming console.<prop> and the supported channels, with typeof staying
# 'object'. (9c) late-consumer conduit shapes: close moved only ONE budget
# batch of the unawaited-write overflow and destructed the rest (SHORT-land /
# wedge / unbounded-RSS); close now drainAll's before res.end and the native
# write path bounds overflow at 64 MiB with a descriptive rejection. Suite
# grows to 25 harnesses.
run_one "p2:module-scope-reject" "$SUITE_DIR/gt_module_scope_reject.js" "GT_MODULE_SCOPE_REJECT_OK"
run_one "p2:console-guard"       "$SUITE_DIR/gt_console_guard.js"       "GT_CONSOLE_GUARD_OK"
run_one "p2:late-consume"        "$SUITE_DIR/gt_late_consume.js"        "GT_LATE_CONSUME_OK"

# X7.1 regression gate: in-body PUSH stream events under the persistent conduit
# topology -- createReadStream 'data'/'end'/'error' marshalled green<->main and
# delivered into the parked body (byte-exact assembly, faithful ENOENT), the
# chunk-shape decode rule (chunks cross as green-realm Uint8Arrays;
# chunk.toString('utf8') is the comma artifact -- the misread behind the
# original "zero data events" probes; util TextDecoder decodes correctly), and
# the file-stream example's full line-at-a-time body shape (sync-handler queue
# + per-line `await conn.write` parks). Suite grows to 26 harnesses.
run_one "stream-events:in-body-push-streams" "$SUITE_DIR/gt_inbody_stream_events.js" "GT_INBODY_STREAM_EVENTS_OK"

# X7.3 regression gate: terminal lifecycle -- destroy-on-settle. A persistent
# body that abandons a stream mid-read (pause + settle) must NOT leak its fd:
# the settle-capture sweep moves the body's owned registry entries to the
# destroy queue and the detached-cb destroy pass releases them on the emb/
# main thread (destroy() closes the fd). T1 pause-abandon (pre-fix: K fds
# open), T2 eof control (autoClose + idempotent destroy). Both modes run in
# one process; sequential spawn shape (deadlock-safe per X7.3a). Suite grows
# to 27 harnesses.
run_one "lifecycle:destroy-on-settle" "$SUITE_DIR/gt_inbody_stream_lifecycle.js" "GT_INBODY_STREAM_LIFECYCLE_OK"

# X7.3a regression gate: concurrent spawn + RPC race. K tight synchronous
# g.spawn calls land while a prior body's continuation is mid-RPC (require /
# instance call): the drive worker holds g_green_mutator_lock for its whole
# iteration and blocks in EmbRpcRoundTrip waiting for main to service the RPC
# queue; the old blocking PersistDrive ScopeMut deadlocked the process in
# EVERY GC mode (pre-fix proof: HANGS rc=124, both modes). Fix D'':
# PersistDrive try-locks the mutator and, while busy, services pending RPCs
# (the detached-cb service path -- emb-isolate JS only, no service path takes
# the mutator lock) with a 250us backoff, so the worker's iteration completes
# and the lock frees. 30 rounds x K=8 = 240 spawns; in-harness 4s/round
# watchdog (RPC-level hangs) + run_one timeout backstop (native wedges).
# Suite grows to 28 harnesses.
run_one "concurrent-spawn:rpc-race" "$SUITE_DIR/gt_concurrent_spawn_rpc.js" "GT_CONC_SPAWN_RPC_OK"

# Gate 29: concurrent-spawn STREAM lifecycle -- the combined shape (the ONLY
# gate covering concurrent persistent spawns AND stream fd accounting).
# T1: K=8 tight-sync spawns, bodies pause-abandon mid-read => destroy-on-settle
# (X7.3) must close every fd even under concurrent settles; T2: EOF control.
# Also a post-X7.3a deadlock soak (the shape hung the process pre-fix).
run_one "concurrent-lifecycle:destroy-on-settle" "$SUITE_DIR/gt_concurrent_stream_lifecycle.js" "GT_CONC_STREAM_LIFECYCLE_OK"

# X7.6 regression gate: the native green timer bridge -- setTimeout /
# setInterval / clearTimeout / clearInterval usable inside green spawn bodies.
# Pre-fix the green realm lifted the embedding realm's setTimeout by RE-PARSING
# its source (the mention-fallback), and the raw lib/timers.js function threw
# `ReferenceError: ErrorCaptureStackTrace is not defined` on the first call (its
# validateFunction closure lost the primordials-only ErrorCaptureStackTrace);
# even with the variables present nothing could SERVICE a green-realm timer list
# (green has no internalBinding('timers') / Environment / uv). The fix is a
# NATIVE bridge (plans/green-threads-x76-green-timers.md): four natives
# installed by InstallGreenAsyncGlobals on every green ctx before RelocateFunction
# (the lift's pass-2b pre-install check now drops the broken re-parse), a
# green-side registry + an emb-side uv_timer mailbox on the gloop daemon loop
# (NOT uv_default_loop -- the one-shot drive blocks the main loop), kTimer
# delivery over the existing green-call inbox spine, and body-scoped
# cancel-on-settle. T1 fire-and-resume + handle shape, T2 clearTimeout no-op
# semantics, T3 setInterval ticks + clearInterval freeze, T4 throwing-callback
# stderr oracle (child process) + in-process survival, T5 settle-cancel prompt
# resolve, T6 delay ordering, T7 persistent/conduit topology. Suite grows to 30
# harnesses.
run_one "green-timers:settimeout-setinterval" "$SUITE_DIR/gt_green_timers.js" "GT_GREEN_TIMERS_OK"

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
