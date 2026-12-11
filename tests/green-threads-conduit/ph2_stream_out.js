'use strict';
// Phase 2 OUTBOUND PIPE — prove both hops with a recording `res` (avoids the
// fork-level 134 double-close that a live http round-trip trips at teardown).
//
//   Hop A: async body writes N chunks via __wrap_conduit_endpoint -> native
//          out_pipe -> uv_async arm -> MAIN-LOOP arm callback -> persisted
//          drain_fn (bound in __conduit_bind BEFORE the drive) -> res.write().
//   Hop B: a recording res mimics http.ServerResponse (write(chunk)->bool, end).
const g = require('green_threads');
const N = 1000;

async function streamBody(id, N) {
  const ep = __wrap_conduit_endpoint(id);
  for (let i = 0; i < N; i++) ep.write('chunk-' + String(i).padStart(4, '0') + '-');
  return { body_writes: N };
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

function main() {
  const ep = g.create_conduit_endpoint();
  const id = ep.id;
  const res = makeRes();

  // Bind main-loop drain runner BEFORE driving (green). drain_fn relays
  // out_pipe -> res.write on the main event-loop thread.
  g.__conduit_bind(id, (eid) => {
    const parts = g.__conduit_drain(eid);
    for (const c of parts) res.write(c);
  });

  const rows = g.__drive_persist([[streamBody, id, N]]);
  Promise.all(rows).then((r) => {
    let parts = g.__conduit_drain(id);
    while (parts.length) { for (const c of parts) res.write(c); parts = g.__conduit_drain(id); }
    res.end();
    ep.close();

    const want = Array.from({ length: N }, (_, i) => 'chunk-' + String(i).padStart(4, '0') + '-').join('');
    const got = res.bytes;
    const probes = [
      ['body returned N writes', r[0].body_writes === N],
      ['res.write called N times', res.count === N],
      ['all bytes delivered FIFO', got === want],
      ['no dropped/duplicated bytes', got.length === want.length],
      ['conduit out_pipe drained empty', g.__conduit_query(id).out_pipe_bytes === 0],
      ['stream ended', res.ended === true],
    ];
    let fail = false;
    for (const [n, ok] of probes) { if (!ok) { fail = true; console.error('  FAIL-', n); } else console.log('  ok  -', n); }
    console.log((fail ? 'PHASE2_FAIL ' : 'PHASE2_OK ') + 'n=' + N + ' writes=' + res.count + ' bytes=' + got.length);
    process.exit(fail ? 1 : 0);
  }).catch((e) => { console.error('DRIVE_REJECT', require('util').inspect(e)); process.exit(1); });
}

main();
