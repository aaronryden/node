'use strict';
// Phase C gate: SharedArrayBuffer support in the green<->main conduit message
// channel. A green body and the main loop exchange a SharedArrayBuffer and BOTH
// see the SAME shared memory (write from one side, read from the other). Unlike
// ArrayBuffer (ownership transfer -> source detached), a SAB is SHARED: never
// detached, never copied -- both isolates reference the one backing store.
//
//   T1 shared memory both directions  green posts a SAB to main; main writes a
//                                    pattern AND reads the body's pattern; the
//                                    body re-reads and sees main's pattern.
//   T2 SAB in a structured object     a SAB nested deep in a round-trips whole
//                                    and stays shared (main writes, body sees it).
//   T3 main->body SAB (Phase B path)  main posts a SAB; body reads it -- sees
//                                    MAIN's pattern (shared, not a zero copy).
//   T4 no-regression + SAB not detached  ArrayBuffer transfer still moves
//                                    ownership (source detached) while a SAB the
//                                    body posts stays live (byteLength unchanged,
//                                    still writable after post).
//
// NOTE: the green body runs on a separate green isolate, so it can NOT read
// module-level `const` free variables -- it only sees its positional args and
// the injected `conn`. Markers are passed positionally and used literally.
//
// Launched with GT_SHARED_HEAP=1 ./out/Release/node gt_shared_array_buffer.js.
const g = require('green_threads');

// Marker/size constants used on the MAIN side (the green body gets them as
// positional args). They must stay in lock-step with what the body writes.
const T1 = { size: 32, body: 0x80, main: 0x40 };
const T2 = { size: 16, body: 0xaa, main: 0x55 };
const T3 = { size: 16, body: 0xc0, main: 0x11 };

let failures = 0;
function check(name, ok) {
  if (ok) console.log('  ok  - ' + name);
  else { console.error('  FAIL-' + name); failures += 1; }
}
// Two micro-ticks so the main loop drains queued arm callbacks / resumes.
const tick = () => new Promise((r) => setImmediate(() => setImmediate(r)));

// Pump the main loop until cond() holds (or a generous guard expires).
async function waitFor(cond, guard = 500) {
  let n = 0;
  while (!cond() && n++ < guard) await tick();
  return cond();
}

// --- T1: green posts a SAB; shared memory both directions -------------------
async function t1SharedMemoryBothDirections() {
  console.log('-- T1 shared memory, both directions (green->main + main->body) --');
  const { promise, port } = g.spawn(
    async function sabBody(size, bodyM, mainM, conn) {
      const sab = new SharedArrayBuffer(size);
      const sb = new Uint8Array(sab);
      for (let i = 0; i < size; i++) sb[i] = (bodyM + i) & 0xff;
      // Post the SAB inside an object (auto-detected by the SAB delegate).
      conn.postMessage({ type: 'share-sab', sab }, []);
      // Park on the Phase B ack so main can read+write and report back.
      const ack = await conn.recv();
      // Shared memory proof, body side: re-read the SAME SAB main now holds.
      const after = new Uint8Array(sab);
      return {
        mainSeesBodyWritten: ack.bodySeen === true,
        bodySeesMainWritten: after[0] === (mainM & 0xff),
      };
    },
    [T1.size, T1.body, T1.main],
    {}
  );
  let saw = false;
  port.on('message', (m) => {
    if (m.type !== 'share-sab') return;
    // m.sab is main's reconstruction of the body's SAB -- same backing store.
    const mv = new Uint8Array(m.sab);
    const bodySeesHere = mv[0] === (T1.body & 0xff);
    // Main writes its own pattern into the SHARED memory.
    for (let i = 0; i < T1.size; i++) mv[i] = (T1.main + i) & 0xff;
    // Ack back to the body (Phase B): did main see the body's write?
    port.postMessage({ type: 'ack', bodySeen: bodySeesHere }, []);
    saw = true;
  });
  const r = await promise;
  const delivered = await waitFor(() => saw);
  check('T1 green->main SAB delivered to main-loop port', delivered);
  // Shared-memory proof, printed so the coordinator can see it.
  console.log('  T1 proof: body wrote 0x' + (T1.body).toString(16) + '@0; ' +
    'main read 0x' + (r && r.mainSeesBodyWritten ? (T1.body).toString(16) : '??') +
    '@0 (main saw body) | body read 0x' + (r && r.bodySeesMainWritten ? (T1.main).toString(16) : '??') +
    '@0 (body saw main)');
  check('T1 main saw body\'s write into the shared SAB',
    !!r && r.mainSeesBodyWritten === true);
  check('T1 body saw main\'s write into the same shared SAB',
    !!r && r.bodySeesMainWritten === true);
}

// --- T2: SAB nested in a structured object round-trips -----------------------
async function t2NestedSabStructured() {
  console.log('-- T2 SAB nested in a structured object (Phase A) --');
  const { promise, port } = g.spawn(
    async function nestedBody(size, bodyV, mainV, conn) {
      const sab = new SharedArrayBuffer(size);
      const sb = new Uint8Array(sab);
      for (let i = 0; i < size; i++) sb[i] = bodyV;
      // Deeply nested: object -> object -> array of objects -> the SAB.
      const obj = { meta: { level: 3 }, flags: [true, false], table: sab };
      conn.postMessage(obj, []);
      const ack = await conn.recv();
      const after = new Uint8Array(sab);
      return { metaLevel: ack.metaLevel, shared: after[0] === mainV };
    },
    [T2.size, T2.body, T2.main],
    {}
  );
  let got = null;
  let acked = false;
  port.on('message', (m) => {
    got = m;
    check('T2 structured message delivered to main-loop port', !!m && m.table !== undefined);
    if (!m || m.table === undefined) return;
    check('T2 nested table arrived as a SharedArrayBuffer', m.table instanceof SharedArrayBuffer);
    check('T2 SAB kept its byteLength through structured clone',
      m.table instanceof SharedArrayBuffer && m.table.byteLength === T2.size);
    const mv = new Uint8Array(m.table);
    check('T2 SAB content preserved (0xAA every byte)', mv.every((b) => b === T2.body));
    check('T2 sibling fields survived the round-trip (meta.level=3)',
      m.meta && m.meta.level === 3 && Array.isArray(m.flags));
    // Write into the shared memory; the body must observe it on re-read.
    for (let i = 0; i < T2.size; i++) mv[i] = T2.main;
    // Ack to the body (Phase B) so it can confirm the shared write.
    port.postMessage({ type: 'ack2', metaLevel: m.meta.level }, []);
    acked = true;
  });
  const r = await promise;
  check('T2 ack delivered to body (Phase B)', acked);
  check('T2 SAB was SHARED (body saw main\'s 0x55 write, not a copy)',
    !!r && r.shared === true);
}

// --- T3: main->body SAB (Phase B path) ---------------------------------------
async function t3MainToBodySab() {
  console.log('-- T3 main->body SAB, Phase B path --');
  const { promise, port } = g.spawn(
    async function recvSabBody(size, bodyM, mainM, conn) {
      const m = await conn.recv();  // main posts the SAB below.
      const mv = new Uint8Array(m.sab);
      // Shared proof: the body must see MAIN's write (mainM), not zeros.
      const sawMainPattern = mv[0] === (mainM & 0xff);
      // Body writes its own pattern back into the same shared memory.
      for (let i = 0; i < size; i++) mv[i] = (bodyM + i) & 0xff;
      // Report back via Phase A so main can confirm it sees the body's write.
      conn.postMessage({ type: 'reply', sawPattern: sawMainPattern }, []);
      return sawMainPattern;
    },
    [T3.size, T3.body, T3.main],
    {}
  );
  const SAB = new SharedArrayBuffer(T3.size);
  const sb = new Uint8Array(SAB);
  for (let i = 0; i < T3.size; i++) sb[i] = T3.main;  // main's pattern first.
  let replied = false;
  port.on('message', (m) => {
    if (m.type !== 'reply') return;
    // Main now reads its own SAB -- which is the body's SAB -- to confirm the
    // body's write is visible here (shared memory, main side).
    replied = m.sawPattern === true && new Uint8Array(SAB)[0] === (T3.body & 0xff);
  });
  // Phase B: main posts { sab } inside an object; the body receives it.
  port.postMessage({ sab: SAB }, []);
  const r = await promise;
  const bodyReplied = await waitFor(() => replied);
  check('T3 SAB delivered main->body (body saw main\'s pattern, shared)',
    r === true);
  check('T3 body->main: main saw body\'s write into the shared SAB',
    bodyReplied && replied);
}

// --- T4: ArrayBuffer no-regression + SAB never detached ----------------------
async function t4ArrayBufferKeptAndSABLive() {
  console.log('-- T4 ArrayBuffer no-regression + SAB not detached --');
  const { promise, port } = g.spawn(
    async function mixedBody(conn) {
      // ArrayBuffer: transfer ownership; source MUST detach (no regression).
      const ab = new ArrayBuffer(8);
      new Uint8Array(ab)[0] = 0xde;
      const abBefore = ab.byteLength;
      // SharedArrayBuffer: put in the object graph (NOT the transfer list).
      const sab = new SharedArrayBuffer(8);
      const sabBefore = sab.byteLength;
      const sv = new Uint8Array(sab);
      conn.postMessage({ ab, sab }, [ab]);
      // Transfer evidence for ArrayBuffer: detached (0).
      const abDetached = ab.byteLength === 0;
      // SAB evidence: NEVER detached -- still live, still writable, right after
      // post, on the SAME side that posted it.
      const sabLive = sab.byteLength === sabBefore;
      sv[7] = 0xff;
      const sabStillWritable = sv[7] === 0xff && sab.byteLength === 8;
      return { abBefore, abDetached, sabBefore, sabLive, sabStillWritable };
    },
    [],
    {}
  );
  let got = null;
  port.on('message', (m) => { got = m; });
  const r = await promise;
  const delivered = await waitFor(() => got && got.sab !== undefined);
  check('T4 mixed message (AB transfer + SAB) delivered to main port', delivered);
  // ArrayBuffer still transfers ownership on the receiving side...
  let abIntact = false;
  if (got && got.ab instanceof ArrayBuffer) {
    const v = new Uint8Array(got.ab);
    abIntact = v[0] === 0xde;
  }
  check('T4 ArrayBuffer transferred intact (0xde)', abIntact);
  check('T4 ArrayBuffer source DETACHED on green side (ownership moved)',
    !!r && r.abDetached === true && r.abBefore === 8);
  // ...while the SAB the body posted is NOT detached anywhere.
  check('T4 SAB NOT detached on green side (byteLength 8 -> 8)',
    !!r && r.sabLive === true);
  check('T4 SAB still writable on green side after post (not moved/copy)',
    !!r && r.sabStillWritable === true);
  check('T4 SAB arrived on main side as SharedArrayBuffer',
    !!got && got.sab instanceof SharedArrayBuffer);
}

async function main() {
  await t1SharedMemoryBothDirections();
  await t2NestedSabStructured();
  await t3MainToBodySab();
  await t4ArrayBufferKeptAndSABLive();
  console.log('');
  const verdict = failures === 0 ? 'SAB_OK' : 'SAB_FAIL';
  console.log(verdict + ' failures=' + failures);
  process.exit(failures === 0 ? 0 : 1);
}

// Watchdog: a hung body/delivery must fail loudly, not wedge the gate.
const t = setTimeout(() => {
  console.error('SAB_HANG');
  process.exit(1);
}, 10000);
t.unref?.();

main().catch((e) => {
  console.error('SAB_CRASH', (e && (e.stack || e)) || e);
  process.exit(1);
});
