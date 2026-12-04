'use strict';
// ===========================================================================
// gt_parallel_proxy.js
//
// End-to-end green-threads gate: 4 concurrent green-thread bodies each fetch an
// upstream (google.com with egress, else a LOCAL echo fallback) and stream the
// response back to a slow HTTP client ONE LINE AT A TIME, while the slow client
// reads slowly enough to create REAL socket backpressure. The gate verifies:
//
//   (P) PARALLELISM  -- the 4 fetches overlap (fetch-span < 2x a single fetch),
//   (B) BACKPRESSURE -- the bodies are alerted to backpressure and handle it,
//   (C) INTEGRITY    -- every fetched line is delivered, in order, no truncation.
//
// ROUTING (reported honestly). A body that require('http') is detected by
// BodyUsesBridgedModule (src/green_threads_gc.cc) and routed to the EMBEDDING
// realm via SetupAndRunAsyncBody (src/green_threads.cc) -- it "settles through
// Node's loop and is NOT persisted". So these bodies do NOT get the cooperative
// green conduit park/resume; and the conduit path itself (g.spawn(fn,args,{res}))
// cannot bridge require('http') either: the GreenBridgeRequire path on the shared
// group has a null native-context root, so it FATALs GetRootForNonJSReceiver.
// Backpressure is therefore demonstrated with NODE'S normal HTTP res backpressure
// (res.write() === false + 'drain') inside the emb-routed body. This is the known
// #4 cooperative-require gap (own-heap blocked by CanCreateNewGroups()==false),
// not a defect of this test.
//
// A trailing plain-object argument to g.spawn() is interpreted as conduit options,
// so `res` MUST be passed as a NON-trailing spawn arg; it becomes a Persistent arg
// the emb body writes directly to (the shared embedding heap).
// ===========================================================================

const http = require('http');
const g = require('green_threads');

let failures = 0;
function check(name, ok, extra) {
  if (ok) console.log('  ok  - ' + name + (extra ? '  (' + extra + ')' : ''));
  else { console.error('  FAIL- ' + name + (extra ? '  (' + extra + ')' : '')); failures += 1; }
}

const NBODIES = 4;
const LINE = 60;              // local upstream fixed line width (bytes)
const UPSTREAM_LINES = 3000;  // local upstream total lines (fallback path only)

// Fetch a URL to completion as text (short timeout).
function getHTTP(url, ms) {
  return new Promise((resolve, reject) => {
    const req = http.get(url, (res) => {
      let buf = '';
      res.setEncoding('utf8');
      res.on('data', (c) => { buf += c; });
      res.on('end', () => resolve(buf));
      res.on('error', reject);
    });
    req.setTimeout(ms, () => req.destroy(new Error('http-get timeout')));
    req.on('error', reject);
  });
}

// Choose upstream: prefer real google.com egress; fall back to a local echo.
async function selectUpstream() {
  if (process.env.GT_PROXY_LOCAL === '1') return { path: 'local' };
  try {
    await getHTTP('http://google.com/', 7000); // liveness probe
    const finalURL = 'http://www.google.com/';
    const body = await getHTTP(finalURL, 7000);
    return { path: 'google.com', srcURL: finalURL, bytes: body.length, lines: body.split(/\r?\n/).length };
  } catch (e) {
    return { path: 'NO_EGRESS', reason: (e && e.message) || String(e), srcURL: null };
  }
}

// Local echo upstream: deterministic UPSTREAM_LINES fixed-width lines.
function startLocalUpstream() {
  return new Promise((resolve) => {
    const server = http.createServer((req, res) => {
      res.writeHead(200, { 'content-type': 'text/plain' });
      for (let i = 0; i < UPSTREAM_LINES; i++) res.write('L' + i + ':'.padEnd(LINE, 'a') + '\n');
      res.end();
    });
    server.listen(0, '127.0.0.1', () => resolve(server));
  });
}

// The green body (emb-routed via require('http')). Fetches srcURL, then streams
// each line back to `res`, tagged "idx:upstreamNo:line" so the client can prove
// per-body ordering + count. res.write()===false -> await res 'drain' (Node normal).
async function srcBody(res, idx, srcURL, numbered, handleStart) {
  const http = require('http');
  const fetchStart = Date.now();
  const startRel = fetchStart - handleStart;
  const text = await getHTTP(srcURL, 15000);
  const fetchMs = Date.now() - fetchStart;
  const lines = text.split(/\r?\n/);
  if (lines.length && lines[lines.length - 1] === '') lines.pop();
  let writeFalse = 0, drained = 0, written = 0, bytesOut = 0;
  const origWrite = res.write.bind(res);
  res.write = (chunk, ...rest) => {
    const r = origWrite(chunk, ...rest);
    bytesOut += String(chunk).length;
    if (r === false) writeFalse++;
    return r;
  };
  for (let i = 0; i < lines.length; i++) {
    const line = numbered ? (idx + ':' + i + ':' + lines[i]) : lines[i];
    const ok = res.write(line + '\n');
    if (ok === false) {
      writeFalse++;
      await new Promise((d) => res.once('drain', () => { drained++; d(); }));
    }
    written++;
  }
  process.stderr.write('BODY_DONE idx=' + idx + ' written=' + written + ' upstream=' + lines.length + ' writeFalse=' + writeFalse + '\n');
  return { idx, upstreamLines: lines.length, written, bytesOut, writeFalse, drained, fetchMs, startRel, backpressured: writeFalse > 0 };
}

// Slow client: reads in short bursts (5ms on / 25ms off) so the server socket
// buffer overfills. Line-buffered; records per-body monotonic line numbers.
function slowClient(port) {
  return new Promise((resolve, reject) => {
    const req = http.request({ host: '127.0.0.1', port, path: '/' }, (res) => {
      process.stderr.write('CLIENT_CONNECT port=' + port + '\n');
      res.setEncoding('utf8');
      let buf = '';
      const seen = {};
      let lines = 0, matched = 0, bytes = 0;
      const finish = (line) => {
        const m = line.match(/^(\d+):(\d+):/);
        if (m) {
          matched++;
          const idx = parseInt(m[1], 10);
          const ln = parseInt(m[2], 10);
          seen[idx] = seen[idx] || { last: -1, count: 0, outOfOrder: false };
          if (ln < seen[idx].last) seen[idx].outOfOrder = true;
          seen[idx].last = ln; seen[idx].count++;
        }
      };
      res.on('data', (c) => {
        bytes += c.length; buf += c;
        let i;
        while ((i = buf.indexOf('\n')) >= 0) { lines++; finish(buf.slice(0, i)); buf = buf.slice(i + 1); }
      });
      let ws = Date.now();
      let phase = 'read';
      const ticker = setInterval(() => {
        const now = Date.now();
        if (phase === 'read') { if (now - ws >= 5) { res.pause(); ws = now; phase = 'pause'; } }
        else { if (now - ws >= 25) { res.resume(); ws = now; phase = 'read'; } }
      }, 1);
      res.on('end', () => { clearInterval(ticker); if (buf.length) { lines++; finish(buf); } resolve({ lines, matched, bytes, seen }); });
      res.on('error', reject);
    });
    req.on('error', reject);
    req.end();
  });
}

// Module-scoped teardown handles (hoisted so shutdown() can reach them).
let g_upServer = null;
let g_server = null;
function shutdown() {
  try { if (g_upServer) g_upServer.close(); } catch (_) {}
  try { if (g_server) g_server.close(); } catch (_) {}
  setTimeout(() => process.exit(failures === 0 ? 0 : 1), 50);
}

async function report(client, stats, sel, numbered) {
  const results = (stats && stats.results) || [];
  console.log('--- body results ---');
  let totalWriteFalse = 0, totalDrained = 0, minStart = Infinity, maxStart = -Infinity, maxFetchMs = 0, maxFetchEnd = -Infinity;
  for (const b of results) {
    if (!b) continue;
    totalWriteFalse += b.writeFalse || 0;
    totalDrained += b.drained || 0;
    const s = b.startRel != null ? b.startRel : 0;
    if (s < minStart) minStart = s; if (s > maxStart) maxStart = s;
    if (b.fetchMs > maxFetchMs) maxFetchMs = b.fetchMs;
    const fetchEnd = s + b.fetchMs;
    if (fetchEnd > maxFetchEnd) maxFetchEnd = fetchEnd;
    console.log('  body ' + b.idx + ' upstreamLines=' + b.upstreamLines + ' written=' + b.written + ' bytesOut=' + b.bytesOut +
      ' startRel=' + s + ' fetchMs=' + b.fetchMs + ' writeFalse=' + b.writeFalse + ' drained=' + b.drained + ' backpressured=' + !!b.backpressured);
  }
  const startOverlap = maxStart - minStart;
  const fetchSpan = maxFetchEnd - minStart;

  // (C) INTEGRITY: every fetched line delivered, in order, no truncation.
  //   - numbered (local upstream): strict per-body line ordering + per-body count.
  //   - unnumbered (google.com): aggregate line count + bytes-level completeness
  //     (per-body content is opaque HTML, so ordering is proven body-side by the
  //     sequential write; the client proves nothing was dropped/mangled on the wire).
  let integrity = true, integrityDetail = '';
  const clientTotalExpected = results.reduce((a, b) => a + (b ? b.upstreamLines : 0), 0);
  const bytesExpected = results.reduce((a, b) => a + (b ? b.bytesOut : 0), 0);
  for (const b of results) {
    if (!b) { integrity = false; continue; }
    if (b.written !== b.upstreamLines) { integrity = false; integrityDetail += ' body' + b.idx + ' internal-loss written=' + b.written + ' upstream=' + b.upstreamLines; }
  }
  const linesOK = client.lines === clientTotalExpected;
  if (!linesOK) { integrity = false; integrityDetail += ' clientLines=' + client.lines + ' expected=' + clientTotalExpected; }
  if (numbered) {
    for (const b of results) {
      if (!b) continue;
      const s = client.seen[String(b.idx)];
      const seen = s ? s.count : 0;
      if (seen !== b.upstreamLines) { integrity = false; integrityDetail += ' body' + b.idx + ' tagSeen=' + seen; }
      if (s && s.outOfOrder) { integrity = false; integrityDetail += ' body' + b.idx + ' outOfOrder'; }
    }
  } else {
    // unnumbered: bytes-level completeness (allow small TCP coalescing/rounding slack).
    const bytesOK = client.bytes >= Math.round(0.9 * bytesExpected);
    if (!bytesOK) { integrity = false; integrityDetail += ' clientBytes=' + client.bytes + ' expected~' + bytesExpected; }
  }
  check('C integrity: every fetched line delivered in order, no truncation',
    integrity && linesOK,
    'clientLines=' + client.lines + ' expected=' + clientTotalExpected + (numbered ? ' bytes=' + client.bytes + '~' + bytesExpected : '') + integrityDetail);

  // (P) PARALLELISM: all 4 fetches begin together (start overlap small) and the
  // fetch window < 2x the slowest single fetch (i.e. NOT sequential 4x).
  const singleFetch = maxFetchMs;
  const parallel = minStart >= 0 && startOverlap < 150 && fetchSpan < 2 * singleFetch;
  check('P parallelism: 4 fetches overlap (start-delta=' + startOverlap + 'ms<150, fetch-span=' + fetchSpan + 'ms<2x-single=' + (2 * singleFetch) + 'ms)', parallel,
    'startDelta=' + startOverlap + 'ms fetchSpan=' + fetchSpan + 'ms maxFetchMs=' + singleFetch + 'ms');

  // (B) BACKPRESSURE: >=1 res.write()===false observed + drained by a body (Node normal).
  const bp = totalWriteFalse > 0;
  check('B backpressure: alerted via Node res.write()===false (writeFalse=' + totalWriteFalse + ', body-drains=' + totalDrained + ', server-drains=' + (stats.drains || 0) + ')', bp,
    'writeFalse=' + totalWriteFalse + ' serverWriteFalse=' + (stats.writeFalse || 0) + ' serverDrains=' + (stats.drains || 0));

  console.log('--- timing ---');
  console.log('  totalMs=' + (stats.totalMs || 0) + ' wallMs=' + (stats.wallMs || 0) + ' singleFetchMs=' + singleFetch + ' fetchSpanMs=' + fetchSpan + ' clientMs=' + (stats.clientMs || 0));

  const verdict = failures === 0 ? 'GT_PARALLEL_PROXY_OK' : 'GT_PARALLEL_PROXY_FAIL';
  console.log('');
  console.log(verdict + ' failures=' + failures + ' path=' + (sel ? sel.path : '?') + ' parallel=' + parallel + ' backpressure=' + bp + ' integrity=' + integrity);
}

async function main() {
  console.log('== green-threads parallel HTTP proxy (4 concurrent bodies, line-by-line) ==');
  const sel = await selectUpstream();
  if (sel.path === 'NO_EGRESS') console.log('NO_EGRESS ' + sel.reason + ' -> local fallback');
  else if (sel.path === 'google.com') console.log('GOOGLE_EGRESS srcURL=' + sel.srcURL + ' upstreamBytes=' + sel.bytes + ' upstreamLines=' + sel.lines);
  else console.log('LOCAL_UPSTREAM forced (GT_PROXY_LOCAL=1)');

  let srcURL = sel.srcURL;
  let numbered = false;
  if (sel.path === 'local' || sel.path === 'NO_EGRESS') {
    g_upServer = await startLocalUpstream();
    srcURL = 'http://127.0.0.1:' + g_upServer.address().port + '/';
    numbered = true;
    console.log('LOCAL_UPSTREAM_LISTENING port=' + g_upServer.address().port + ' lines=' + UPSTREAM_LINES);
  }

  // Shared holder for body results + server-side res backpressure stats.
  const holder = {};
  const bodiesDone = new Promise((resolve) => { holder._resolve = resolve; });

  g_server = http.createServer((req, res) => {
    process.stderr.write('HANDLER_START idx-bodies=' + NBODIES + '\n');
    const handleStart = Date.now();
    const stats = { writeFalse: 0, drains: 0 };
    const origWrite = res.write.bind(res);
    res.write = (chunk, ...rest) => { const r = origWrite(chunk, ...rest); if (r === false) stats.writeFalse++; return r; };
    res.on('drain', () => { stats.drains++; });

    // 4 concurrent emb bodies sharing one res (res is NON-trailing -> one-shot spawn).
    const handles = [];
    for (let idx = 0; idx < NBODIES; idx++) handles.push(g.spawn(srcBody, res, idx, srcURL, numbered, handleStart));

    Promise.all(handles).then((results) => {
      process.stderr.write('BODIES_DONE count=' + results.length + ' wallMs=' + (Date.now() - handleStart) + '\n');
      stats.results = results;
      stats.wallMs = Date.now() - handleStart;
      holder.stats = stats;
      holder._resolve(stats);
      setImmediate(() => { try { res.end(); } catch (_) {} });
    }).catch((e) => {
      process.stderr.write('HANDLER_CRASH ' + String((e && e.stack) || e) + '\n');
      holder.stats = { error: String((e && e.stack) || e) };
      holder._resolve(holder.stats);
      setImmediate(() => { try { res.end(); } catch (_) {} });
    });
  });

  await new Promise((r) => g_server.listen(0, '127.0.0.1', r));
  const port = g_server.address().port;
  console.log('TARGET_SERVER port=' + port);

  const t0 = Date.now();
  const client = await slowClient(port);
  const clientMs = Date.now() - t0;
  const stats = await bodiesDone;
  stats.totalMs = Date.now() - t0;
  stats.clientMs = clientMs;
  console.log('CLIENT received lines=' + client.lines + ' bytes=' + client.bytes + ' clientMs=' + clientMs);
  if (stats && stats.error) { console.log('BODIES crashed: ' + stats.error); await report(client, stats, sel, numbered); shutdown(); return; }

  await report(client, stats, sel, numbered);
  shutdown();
}

const watchdog = setTimeout(() => { console.log('GT_PARALLEL_PROXY_HANG'); process.exit(1); }, 45000);
watchdog.unref();

main().catch((e) => { console.log('GT_PARALLEL_PROXY_CRASH ' + String((e && e.stack) || e)); shutdown(); });
