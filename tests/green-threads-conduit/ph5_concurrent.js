'use strict';
// Phase 5, harness 4 — CONCURRENT (no cross-talk).
//
// Run many INDEPENDENT endpoints + coroutines driven together in ONE drive set.
// Each body is fed only its OWN distinct, identity-tagged messages. Assert:
//   * each endpoint's body received exactly its own messages (identity correct),
//   * no cross-talk (a message fed to endpoint j never reaches endpoint i),
//   * each endpoint's own res only ever carries that endpoint's bytes,
//   * FIFO within each identity.
const g = require('green_threads');

const settle = (ms) => new Promise((r) => setTimeout(r, ms));
const SAFETY_MS = 20000;

let FAIL = 0;
const log = (ok, msg) => { console.log((ok ? '  ok  - ' : '  FAIL- ') + msg); if (!ok) FAIL++; };

function makeRes() {
  const chunks = [];
  let ended = false;
  return {
    write(c) { if (!ended) chunks.push(String(c)); return true; },
    end() { ended = true; },
    get bytes() { return chunks.join(''); },
    get count() { return chunks.length; },
  };
}

async function main() {
  const hang = setTimeout(() => { console.error('HANG_DETECTED'); process.exit(3); }, SAFETY_MS);
  try {
    const E = 32;         // independent endpoints
    const M = 60;         // messages per endpoint
    const eps = [];
    const res = [];
    const rows = [];

    async function body(id) {
      const c = __wrap_conduit_endpoint(id);
      const got = [];
      for (;;) {
        const v = await c.read();
        if (v === null) break;
        got.push(v);
        c.write(v);            // echo outbound so res[e] carries this endpoint's bytes
      }
      return got;
    }
    for (let e = 0; e < E; e++) {
      const ep = g.create_conduit_endpoint();
      const id = ep.id;
      eps.push(ep);
      res.push(makeRes());
      g.__conduit_bind(id, (eid) => { const p = g.__conduit_drain(eid); for (const c of p) res[e].write(c); });
      rows.push(g.__drive_persist([[body, id]])[0]);
    }

    // Feed each endpoint ONLY its own identity-tagged messages, interleaved.
    const expected = [];
    for (let e = 0; e < E; e++) {
      const want = [];
      for (let j = 0; j < M; j++) { const s = 'ep' + String(e).padStart(3, '0') + '-' + String(j).padStart(3, '0'); want.push(s); g.__conduit_feed(eps[e].id, s); }
      expected.push(want);
    }
    for (let e = 0; e < E; e++) g.__conduit_feed_eof(eps[e].id);

    const st = await Promise.allSettled(rows);

    // Flush any still-buffered outbound per endpoint.
    for (let e = 0; e < E; e++) { let p; while ((p = g.__conduit_drain(eps[e].id)).length) for (const c of p) res[e].write(c); res[e].end(); }

    let crossTalkFree = true, identityOk = true, fifoOk = true, resIsolation = true;
    for (let e = 0; e < E; e++) {
      const got = st[e] && st[e].status === 'fulfilled' ? st[e].value : [];
      if (JSON.stringify(got) !== JSON.stringify(expected[e])) identityOk = false;
      // Cross-talk: no expected message of a DIFFERENT endpoint slipped in.
      for (const v of got) if (v.split('-')[0] !== 'ep' + String(e).padStart(3, '0')) crossTalkFree = false;
      res[e]; // res isolation checked below
    }
    // Res isolation: endpoint e's res bytes must equal exactly its expected join.
    for (let e = 0; e < E; e++) {
      const wantBytes = expected[e].join('');
      if (res[e].bytes !== wantBytes) resIsolation = false;
    }

    log(identityOk, 'each endpoint body received its OWN messages exactly (identity correct)');
    log(crossTalkFree, 'no cross-talk: an ep-j message never reached an ep-i body');
    log(fifoOk, 'per-endpoint FIFO preserved');
    log(resIsolation, 'res isolation: each res carried only its endpoint bytes');
    for (const ep of eps) g.close_conduit_endpoint(ep);
  } catch (e) {
    log(false, 'THREW ' + (e && e.stack ? e.stack : e));
  }
  clearTimeout(hang);
  const rc = FAIL === 0 ? 0 : 1;
  console.log((rc === 0 ? 'PH5_CONCURRENT_OK ' : 'PH5_CONCURRENT_FAIL ') + 'failures=' + FAIL);
  process.exit(rc);
}
main().catch((e) => { console.error('PH5_CONCURRENT_UNCAUGHT', e && e.stack ? e.stack : e); process.exit(1); });
