'use strict';
// Phase 4 OUTBOUND PRESSURE -- active backpressure (park-on-write).
//
// Mirror of the inbound read() park/resume, but for conn.write(). A green body
// whose writes exceed the endpoint outbound budget PARKS on a green Promise
// instead of just enqueuing; the body stays parked until downstream frees
// capacity (the res 'drain' event), which arms the drive set so DriveResumePass
// resolves the parked write and the body retries its next write into the freed
// slot. The chunk is enqueued to the endpoint out_overflow at park time (so it is
// relayed to res on the next drain), guaranteeing every chunk is delivered.
//
// Harness: driven manually in the suite style (create_conduit_endpoint +
// __wrap_conduit_endpoint + __drive_persist). Because green bodies in this fork
// capture only their spawn arguments + globals (never a bridged module lexical),
// the body receives N/CHUNK as arguments and computes its own payload; main()
// observes progress via a main-thread relay counter `got` (not
// __conduit_query -- its delivered_bytes does not count relayed chunks).
// __drive_rearm() is the manual stand-in for the res 'drain' wake (in
// lib/green_threads.js the res 'drain' handler relays out_onto res, then calls
// native.__drive_rearm()). Fork-safe: recording `res` (no fork) -> exit 0.
const g = require('green_threads');

const N = 40;              // chunks total (640B payload)
const CHUNK = 16;          // fixed-width payload per chunk (predict overflow)
const BUDGET = 64;         // < N*CHUNK so the body overflows & parks in one pass

function pad(payload) {
  let s = 'c' + payload;
  while (s.length < CHUNK) s += '0';
  return s.substring(0, CHUNK);
}

function makeRes() {
  const chunks = [];
  let ended = false;
  return {
    writable: true,
    write(chunk) { if (!ended) chunks.push(String(chunk)); return true; },
    end() { ended = true; },
    get bytes() { return chunks.join(''); },
    get count() { return chunks.length; },
    get ended() { return ended; },
  };
}

// Green body: SELF-CONTAINED -- references only its spawn arguments (id, n,
// chunk). In-budget writes resolve immediately (passive); the first write that
// would exceed the budget returns a parked green Promise the body awaits.
async function outboundBody(id, n, chunk) {
  const conn = __wrap_conduit_endpoint(id);
  let last = -1;
  for (let i = 0; i < n; i++) {
    // Inlined payload (body must be self-contained: no module-lexical refs).
    let p = 'c' + i;
    while (p.length < chunk) p += '0';
    p = p.substring(0, chunk);
    await conn.write(p);
    last = i;
  }
  return { written: n, last };
}

function main() {
  const ep = g.create_conduit_endpoint();
  const id = ep.id;
  // Force active backpressure: cap the budget below one body pass so the body
  // overflows and parks instead of delivering everything in one shot.
  g.__conduit_set_budget(id, BUDGET);
  const res = makeRes();

  // The only thing main() can observe about delivery is what it relays out.
  // Count relayed chunks here (main-thread) -- not query().delivered_bytes.
  let got = 0;
  const relay = () => {
    let parts = g.__conduit_drain(id);
    for (const c of parts) { res.write(c); got++; }
  };
  g.__conduit_bind(id, () => { relay(); });

  const rows = g.__drive_persist([[outboundBody, id, N, CHUNK]]);
  const tick = () => new Promise((r) => setImmediate(r));

  // Track green-body settlement without Promise.isPending (not implemented).
  let settledCount = 0;
  for (const r of rows) {
    r.then(() => { settledCount++; }, () => { settledCount++; });
  }
  const bodySettled = () => settledCount >= rows.length && rows.length > 0;

  (async () => {
    // 1) Let the body run its first pass WITHOUT rearm: it delivers the in-budget
    //    burst then PARKS on the write that overflows.
    await tick();
    await tick();
    const q0 = g.__conduit_query(id);
    relay(); // downstream consumes what it can -- parked writes stay buffered.

    const totalBytes = N * CHUNK;

    // (a) BACKPRESSURE-PARK: some bytes are buffered (out_pipe or overflow > 0)
    //     but the body has NOT finished -- it parked mid-stream with chunks
    //     waiting for downstream capacity. Memory is bounded (in budget), not
    //     growing unboundedly.
    const buffered = q0.out_pipe_bytes + q0.overflow_bytes;
    relay();
    const q1 = g.__conduit_query(id);
    const parked = buffered > 0 && got < N && !bodySettled();
    console.log('  -- after 1st pass (no rearm): got=' + got +
      ' out_pipe_bytes=' + q1.out_pipe_bytes +
      ' overflow_bytes=' + q1.overflow_bytes +
      ' buffered_at_park=' + buffered + ' parked=' + parked);

    // (b) DRAIN-RESUME: free downstream capacity one step at a time. Each step:
    //     __drive_rearm() == res 'drain' wake -> DriveResumePass resolves the
    //     parked write -> body advances (re-parking if it overflows again) ->
    //     tick() runs a drive pass -> relay() consumes onto res.
    let result = null;
    let maxOut = q1.out_pipe_bytes;
    let steps = 0;
    while (!result && steps < 5000) {
      g.__drive_rearm();
      await tick();
      await tick();
      const q = g.__conduit_query(id);
      maxOut = Math.max(maxOut, q.out_pipe_bytes);
      relay();
      if (bodySettled()) {
        try {
          const settled = await Promise.all(rows);
          result = settled[0];
        } catch (e) {
          console.error('DRIVE_REJECT', e && e.stack ? e.stack : e);
          process.exit(1);
        }
      }
      steps++;
    }

    // Final relay: drain anything still buffered onto res (last burst + overflow).
    let parts = g.__conduit_drain(id);
    while (parts.length) { for (const c of parts) res.write(c); parts = g.__conduit_drain(id); }
    res.end();
    await tick();
    const qEnd = g.__conduit_query(id);
    const want = Array.from({ length: N }, (_, i) => pad(i)).join('');

    const probes = [
      ['body parked after the in-budget burst (backpressure engaged)', parked],
      ['all N writes completed (no stuck body)', result && result.written === N && result.last === N - 1],
      ['res received every chunk', res.count === N],
      ['all bytes delivered FIFO (none lost / duped / reordered)', res.bytes === want],
      ['no out-of-range last index', result && result.last === N - 1],
      ['out_pipe never exceeded budget (bounded memory)', maxOut <= BUDGET],
      ['body progressed past the park via drain-resume', steps > 0],
      ['conduit drained to empty at end', qEnd.out_pipe_bytes === 0],
      ['no overflow left behind', qEnd.overflow_bytes === 0],
      ['stream end signalled', res.ended === true],
    ];
    let fail = false;
    for (const [name, ok] of probes) {
      if (!ok) { fail = true; console.error('  FAIL-', name); }
      else console.log('  ok  -', name);
    }
    console.log((fail ? 'PH4_OUTPRESSURE_FAIL ' : 'PH4_OUTPRESSURE_OK ') +
      'N=' + N + ' budget=' + BUDGET + ' delivered=' + res.count +
      ' bytes=' + res.bytes.length + ' steps=' + steps + ' max_out_pipe=' + maxOut);
    g.close_conduit_endpoint(ep);
    process.exit(fail ? 1 : 0);
  })().catch((e) => {
    console.error('OUTPRESSURE_CRASH', e && e.stack ? e.stack : e);
    process.exit(1);
  });
}

main();
