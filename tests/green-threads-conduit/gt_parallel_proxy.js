'use strict';
// ===========================================================================
// gt_parallel_proxy.js
//
// End-to-end green-threads gate: 4 concurrent GREEN-thread bodies each fetch an
// upstream (google.com with egress, else a LOCAL echo fallback) and stream the
// response back to a slow HTTP client ONE LINE AT A TIME, while the slow client
// reads slowly enough to create REAL socket backpressure. The gate verifies:
//
//   (P) PARALLELISM  -- the 4 fetches overlap (fetch-span < 2x a single fetch)
//   (B) BACKPRESSURE -- the bodies are alerted to backpressure and handle it
//   (C) INTEGRITY    -- every fetched line is delivered, in order, no truncation
//   (D) FAITHFUL ERRORS -- a req.setTimeout/destroy timeout path rejects the
//       green await with a faithful Error (blackhole upstream, B5c)
//
// ROUTING (B5c onward -- bodies run on the GREEN path; Batch 6 flip made
// green the DEFAULT for every async body, the opt-in hatch is gone).
// The body carries NO require and NO bridged-module identifier and rides the
// green RPC path. The two live emb handles the body needs ride as RPC MARKERS
// in the spawn args:
// http.get is classified {kind:'fn'} (process-lifetime method registry) and
// the shared ServerResponse is classified {kind:'instance'} with its FULL
// method surface (the 4 bodies land on DIFFERENT drive workers; each worker
// builds its own local proxy -- an id-only marker would be the R5 cross-worker
// honest error). The body resolves both markers with __rpcLive on its own
// worker thread. Backpressure is REAL Node HTTP backpressure reached through
// the instance proxy: res.write() === false + res.once('drain', cb).
//
// Criterion (D): a blackhole upstream (accepts, never responds) + a doomed
// fetch with a short req.setTimeout -> req.destroy(new Error('http-get
// timeout')) must reject the green await with a faithful Error (Errors round
// trip through the V8 structured-clone serializer in both directions).
//
// Criterion (f) lifetime: the bodies settle, the handler ends the shared res
// AFTER Promise.all, and the emb sockets close after the drive -- the auto
// close/error notify listeners inert-mark the gone-body proxies / free their
// queue entries. A clean exit with the OK token is the assertion (no leak,
// no UAF on proxies whose emb object outlives or dies with the body).
//
// A trailing plain-object argument to g.spawn() is interpreted as conduit
// options, so `res` MUST be passed as a NON-trailing spawn arg (the last arg
// here is a number).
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
// B5c: 6000 lines x ~72B x 4 bodies ~= 1.7MB total -- comfortably past the
// ~836KB kernel-absorption + HWM boundary so res.write()===false fires
// repeatedly during the client crush window (3000 lines = 835KB sat 1KB
// below the boundary on this host).
const UPSTREAM_LINES = 6000;  // local upstream total lines per body

// Fetch a URL to completion as text (short timeout). EMB SIDE (the gate's own
// egress probe + upstream selection never spawn a green body).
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
// B5c: the LOCAL numbered upstream is the default data source. The
// backpressure criterion needs the source to supply more bytes than the
// loopback buffers can absorb (~795KB measured on this host): RPC-paced
// green writes only push res.write()===false once the total exceeds
// kernel-absorption + HWM (~836KB). google.com supplies ~375KB -- it can
// NEVER trigger backpressure at proxy pace -- while the local upstream
// deterministically supplies UPSTREAM_LINES x NBODIES bytes plus numbered
// lines for strict per-body order (C). GT_PROXY_GOOGLE=1 opts into the
// egress-realism path (backpressure is NOT testable there; B will fail).
async function selectUpstream() {
  if (process.env.GT_PROXY_GOOGLE === '1') {
    try {
      await getHTTP('http://google.com/', 7000); // liveness probe
      const finalURL = 'http://www.google.com/';
      const body = await getHTTP(finalURL, 7000);
      return { path: 'google.com', srcURL: finalURL, bytes: body.length, lines: body.split(/\r?\n/).length };
    } catch (e) {
      return { path: 'NO_EGRESS', reason: (e && e.message) || String(e), srcURL: null };
    }
  }
  return { path: 'local' };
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

// Blackhole upstream (criterion D): accepts connections and NEVER responds --
// a fetch against it can only end via the client-side timeout path.
function startBlackhole() {
  return new Promise((resolve) => {
    const server = http.createServer(() => { /* never respond */ });
    server.listen(0, '127.0.0.1', () => resolve(server));
  });
}

// The green body (B5c: GREEN-routed -- no require, no bridged identifier).
// fetchFn/resLive arrive as RPC markers and resolve via __rpcLive on this
// body's own worker. Fetches srcURL, then streams each line back to `res`,
// tagged "idx:upstreamNo:line" so the client can prove per-body ordering +
// count. res.write()===false -> await res 'drain' through the instance proxy.
// idx 0 additionally runs the criterion-(D) doomed fetch (blackhole upstream).
async function srcBody(fetchFn, resLive, idx, srcURL, numbered, blackholeURL, handleStart) {
  const fetchUpstream = __rpcLive(fetchFn);
  const res = __rpcLive(resLive);
  // Leading await: parks the body until the first drive pass so every RPC
  // below runs on this body's worker with its RPC affinity pinned (a promise
  // RPC issued during prime would carry a null affinity).
  await null;

  async function fetchText(target, ms) {
    return new Promise((resolve, reject) => {
      const req = fetchUpstream(target, (up) => {
        let buf = '';
        up.setEncoding('utf8');
        up.on('data', (c) => { buf += c; });
        up.on('end', () => resolve(buf));
        up.on('error', reject);
      });
      req.setTimeout(ms, () => req.destroy(new Error('http-get timeout')));
      req.on('error', reject);
    });
  }

  const fetchStart = Date.now();
  const startRel = fetchStart - handleStart;
  const text = await fetchText(srcURL, 15000);
  const fetchMs = Date.now() - fetchStart;
  const lines = text.split(/\r?\n/);
  if (lines.length && lines[lines.length - 1] === '') lines.pop();
  let writeFalse = 0, drained = 0, written = 0, bytesOut = 0;
  for (let i = 0; i < lines.length; i++) {
    const line = numbered ? (idx + ':' + i + ':' + lines[i]) : lines[i];
    const chunk = line + '\n';
    const ok = res.write(chunk);
    bytesOut += chunk.length;
    if (ok === false) {
      writeFalse++;
      await new Promise((d) => res.once('drain', () => { drained++; d(); }));
    }
    written++;
  }

  // Criterion (D): the doomed fetch -- blackhole upstream, short timeout.
  // The timeout callback runs on the green side (handler delivery), calls
  // req.destroy(new Error(...)) through the instance proxy, and the emb
  // 'error' event must come back as a faithful Error rejection. The timeout
  // budget is an INLINE literal: module-scope free variables are not
  // reliably lifted onto the green body's context.
  let doomed = null;
  if (idx === 0 && blackholeURL) {
    const doomedStart = Date.now();
    const doomedEvents = [];
    try {
      await new Promise((resolve, reject) => {
        const rq = fetchUpstream(blackholeURL, (up) => {
          doomedEvents.push('resp@' + (Date.now() - doomedStart));
        });
        rq.setTimeout(400, () => {
          doomedEvents.push('timeout@' + (Date.now() - doomedStart));
          rq.destroy(new Error('http-get timeout'));
        });
        rq.on('error', (e) => {
          doomedEvents.push('error@' + (Date.now() - doomedStart) + ':' + String((e && e.message) || e));
          reject(e);
        });
        rq.on('close', () => doomedEvents.push('close@' + (Date.now() - doomedStart)));
      });
      doomed = { ran: true, rejected: false, ms: Date.now() - doomedStart, events: doomedEvents };
    } catch (e) {
      doomed = {
        ran: true, rejected: true, ms: Date.now() - doomedStart,
        isErr: e instanceof Error,
        msg: String((e && e.message) || e),
        events: doomedEvents,
      };
    }
  }

  return { idx, upstreamLines: lines.length, written, bytesOut, writeFalse, drained, fetchMs, startRel, backpressured: writeFalse > 0, doomed };
}

// Slow client: B5c crush phase -- stops reading ENTIRELY at first so the
// server-side buffers overflow against the RPC-paced green writes (the proxy
// path paces each write through an RPC round-trip, ~0.8ms/write; a pure duty
// cycle never overflows the buffers at that rate), making res.write()===false
// REAL backpressure. Then reads in short bursts (3ms on / 60ms off -- a ~5%
// duty cycle) to drain gradually. Line-buffered; records per-body monotonic
// line numbers.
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
      const onData = (c) => {
        bytes += c.length; buf += c;
        let i;
        while ((i = buf.indexOf('\n')) >= 0) { lines++; finish(buf.slice(0, i)); buf = buf.slice(i + 1); }
      };
      // B5c: CRUSH phase. During the window the client attaches NEITHER a
      // 'data' listener NOR resumes: the response stream stays paused, the
      // kernel receive buffer is never drained, and TCP backpressure reaches
      // the server -- its res.write()===false fires once the loopback buffers
      // overflow (~800KB measured on this host). Attaching 'data' up front
      // would auto-resume the stream and drain the buffers, defeating the
      // crush (writeFalse stayed 0 even at 835KB). After the window, attach
      // 'data' + resume: every buffered byte flows (line counting / C
      // integrity intact) and the server 'drain' events unblock the bodies'
      // drain-await. The duty cycle then drains in 3ms bursts so backpressure
      // stays honest through the tail.
      let ws = Date.now();
      let phase = 'crush';
      const crushUntil = ws + 1500;
      const ticker = setInterval(() => {
        const now = Date.now();
        if (phase === 'crush') {
          if (now >= crushUntil) { res.on('data', onData); res.resume(); ws = now; phase = 'read'; }
        } else if (phase === 'read') { if (now - ws >= 3) { res.pause(); ws = now; phase = 'pause'; } }
        else { if (now - ws >= 60) { res.resume(); ws = now; phase = 'read'; } }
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
let g_blackhole = null;
function shutdown() {
  try { if (g_upServer) g_upServer.close(); } catch (_) {}
  try { if (g_server) g_server.close(); } catch (_) {}
  try { if (g_blackhole) g_blackhole.close(); } catch (_) {}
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
      ' startRel=' + s + ' fetchMs=' + b.fetchMs + ' writeFalse=' + b.writeFalse + ' drained=' + b.drained + ' backpressured=' + !!b.backpressured +
      (b.doomed ? ' doomed=' + JSON.stringify(b.doomed) : ''));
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
      // Local upstream is deterministic: every body must have fetched exactly
      // UPSTREAM_LINES. Delivered==fetched alone would hide an early-terminating
      // fetch (e.g. a lost 'end' replay), so pin the fetched count on this path.
      if (b.upstreamLines !== UPSTREAM_LINES) { integrity = false; integrityDetail += ' body' + b.idx + ' fetch-truncated fetched=' + b.upstreamLines + '/' + UPSTREAM_LINES; }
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
  check('B backpressure: alerted via res.write()===false through the instance proxy (writeFalse=' + totalWriteFalse + ', body-drains=' + totalDrained + ', server-drains=' + (stats.drains || 0) + ')', bp,
    'writeFalse=' + totalWriteFalse + ' serverWriteFalse=' + (stats.writeFalse || 0) + ' serverDrains=' + (stats.drains || 0));

  // (D) FAITHFUL ERRORS: the setTimeout/destroy timeout path rejects the green
  // await with a faithful Error carrying the honest message.
  const d0 = results[0] && results[0].doomed;
  const dOK = !!(d0 && d0.ran && d0.rejected && d0.isErr && /timeout/.test(d0.msg || ''));
  check('D faithful errors: setTimeout/destroy timeout rejects green await with Error', dOK,
    d0 ? ('rejected=' + d0.rejected + ' isErr=' + d0.isErr + ' msg=' + d0.msg) : 'no doomed run');

  console.log('--- timing ---');
  console.log('  totalMs=' + (stats.totalMs || 0) + ' wallMs=' + (stats.wallMs || 0) + ' singleFetchMs=' + singleFetch + ' fetchSpanMs=' + fetchSpan + ' clientMs=' + (stats.clientMs || 0));

  const verdict = failures === 0 ? 'GT_PARALLEL_PROXY_OK' : 'GT_PARALLEL_PROXY_FAIL';
  console.log('');
  console.log(verdict + ' failures=' + failures + ' path=' + (sel ? sel.path : '?') + ' parallel=' + parallel + ' backpressure=' + bp + ' integrity=' + integrity + ' faithfulErrors=' + dOK);
}

async function main() {
  console.log('== green-threads parallel HTTP proxy (4 concurrent GREEN bodies, line-by-line) ==');
  const sel = await selectUpstream();
  if (sel.path === 'NO_EGRESS') console.log('NO_EGRESS ' + sel.reason + ' -> local fallback');
  else if (sel.path === 'google.com') console.log('GOOGLE_EGRESS srcURL=' + sel.srcURL + ' upstreamBytes=' + sel.bytes + ' upstreamLines=' + sel.lines);
  else console.log('LOCAL_UPSTREAM (default numbered path, ' + UPSTREAM_LINES + ' lines/body)');

  let srcURL = sel.srcURL;
  let numbered = false;
  if (sel.path === 'local' || sel.path === 'NO_EGRESS') {
    g_upServer = await startLocalUpstream();
    srcURL = 'http://127.0.0.1:' + g_upServer.address().port + '/';
    numbered = true;
    console.log('LOCAL_UPSTREAM_LISTENING port=' + g_upServer.address().port + ' lines=' + UPSTREAM_LINES);
  }
  g_blackhole = await startBlackhole();
  const blackholeURL = 'http://127.0.0.1:' + g_blackhole.address().port + '/';
  console.log('BLACKHOLE port=' + g_blackhole.address().port);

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

    // 4 concurrent GREEN bodies sharing one res, spawned as ONE spawnAll task
    // set: a single RunTasks drives them on separate worker isolates in true
    // parallel (per-body g.spawn would block main between bodies and run them
    // SEQUENTIALLY). http.get rides as an {kind:'fn'} RPC marker, res as a
    // full-surface {kind:'instance'} marker (both classified at spawn); the
    // last arg of each task is a number, so this never hits the
    // conduit-options trap.
    const tasks = [];
    for (let idx = 0; idx < NBODIES; idx++)
      tasks.push([srcBody, http.get, res, idx, srcURL, numbered, blackholeURL, handleStart]);

    g.spawnAll(tasks).then(async (rows) => {
      const results = await Promise.all(rows);
      process.stderr.write('BODIES_DONE count=' + results.length + ' wallMs=' + (Date.now() - handleStart) + '\n');
      stats.results = results;
      stats.wallMs = Date.now() - handleStart;
      holder.stats = stats;
      holder._resolve(stats);
      // Criterion (e): the handler owns res.end() AFTER all bodies settled.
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
