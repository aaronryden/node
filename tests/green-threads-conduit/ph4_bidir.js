'use strict';
// Phase 4 (task 1) BIDIRECTIONAL INTEGRATION.
//
// ONE green body, ONE conduit endpoint, streaming OUT and reading IN
// SIMULTANEOUSLY and CONCURRENTLY on the same endpoint (outbound arm + inbound
// arm are separate uv_async handles, so they must not race):
//
//   Main loop (event-loop thread) bursts K inbound messages into the endpoint's
//   in_pipe (they queue FIFO), then sends EOF. The body, each iteration:
//     reads one inbound msg (parks on conn.read()),
//     writes back a transformed 'echo:<msg>'   (outbound hop A),
//     writes its own 'gen:<i>'                  (outbound hop B, independent),
//   then parks again on the next read. Because the main loop pre-fed all K, some
//   reads are drained from buffered in_pipe while the body is concurrently
//   writing outbound -- proving inbound delivery + outbound drain coexist.
//
// Verifies:
//   (a) all K inbound consumed in FIFO order (in the body's own result),
//   (b) all K echoes + K gens delivered through the outbound pipe in FIFO order,
//   (c) no lost / duplicated / corrupted byte,
//   (d) drive-pass reentrancy depth stayed <= 1 (no nested drive from the
//       concurrent inbound/outbound arm callbacks).
// Fork-safe: recording `res` (no fork) -> both ends exit 0 with out/Release/node.
const g = require('green_threads');

const K = 500;

async function bidirBody(id) {
  const conn = __wrap_conduit_endpoint(id);
  const inbound = [];
  const echoed = [];
  const generated = [];
  for (;;) {
    const msg = await conn.read();          // parks; resumed by main-loop feed
    if (msg === null) break;                // EOF ends the read loop
    inbound.push(msg);
    echoed.push('echo:' + msg);              // outbound hop A (inbound-derived)
    conn.write('echo:' + msg);
    conn.write('gen:' + inbound.length);    // outbound hop B (independently generated)
  }
  return { inbound, echoed, generated };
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

  // Bind the main-loop drain runner BEFORE driving -- relays out_pipe -> res.write.
  g.__conduit_bind(id, (eid) => {
    const parts = g.__conduit_drain(eid);
    for (const c of parts) res.write(c);
  });

  const rows = g.__drive_persist([[bidirBody, id]]);

  // Burst-feed all K inbound messages (they queue FIFO in in_pipe), then EOF.
  const inmsgs = [];
  for (let i = 0; i < K; i++) {
    const m = 'msg' + String(i).padStart(5, '0');
    inmsgs.push(m);
    g.__conduit_feed(id, m);
  }
  g.__conduit_feed_eof(id);

  Promise.all(rows).then(async (results) => {
    // Flush any outbound chunks still buffered in the pipe.
    let parts = g.__conduit_drain(id);
    while (parts.length) { for (const c of parts) res.write(c); parts = g.__conduit_drain(id); }
    res.end();

    const r = results[0];

    // (a) inbound consumed in FIFO order inside the body.
    const inboundOk = r.inbound.length === K &&
      JSON.stringify(r.inbound) === JSON.stringify(inmsgs);

    // (b) outbound: echo:<msg> then gen:<n> per iteration, in FIFO order.
    const expectedOut = [];
    for (let i = 0; i < K; i++) {
      expectedOut.push('echo:' + inmsgs[i]);
      expectedOut.push('gen:' + (i + 1));
    }
    const expectedBytes = expectedOut.join('');
    const gotBytes = res.bytes;
    const outboundOk =
      gotBytes === expectedBytes &&
      res.count === expectedOut.length &&
      JSON.stringify(gotBytes.split('')) === JSON.stringify(expectedBytes.split(''));

    // (c) no lost bytes: body echoed every inbound exactly once, in order.
    const expectedEchoed = inmsgs.map((m) => 'echo:' + m);
    const echoedOk = r.echoed.length === K &&
      JSON.stringify(r.echoed) === JSON.stringify(expectedEchoed);

    // (d) no nested drive reentrancy (inbound feed arm + outbound drain arm are
    //     separate; a resume pass only runs off its own arm callback).
    const depth = g.__drive_depth_probe();
    const depthOk = depth.max_depth <= 1;

    const probes = [
      ['drive set returned (body settled)', r && typeof r.inbound === 'object'],
      ['all K inbound consumed in FIFO order', inboundOk],
      ['all K echoes delivered in FIFO order', echoedOk],
      ['all K gens + echoes outbound, FIFO intact', outboundOk],
      ['no outbound drops / dupes / corruption', res.count === expectedOut.length && gotBytes.length === expectedBytes.length],
      ['drive-pass reentrancy depth stayed <= 1', depthOk],
      ['stream flushed fully', res.ended === true],
    ];
    let fail = false;
    for (const [name, ok] of probes) {
      if (!ok) { fail = true; console.error('  FAIL-', name); }
      else console.log('  ok  -', name);
    }
    console.log((fail ? 'PH4_BIDIR_FAIL ' : 'PH4_BIDIR_OK ') +
      'K=' + K + ' inbound=' + r.inbound.length +
      ' outbound=' + res.count + ' bytes=' + gotBytes.length +
      ' depth_max=' + depth.max_depth);
    g.close_conduit_endpoint(ep);
    process.exit(fail ? 1 : 0);
  }).catch((e) => {
    console.error('PH4_BIDIR_DRIVE_REJECT', e && e.stack ? e.stack : e);
    process.exit(1);
  });
}

main();
