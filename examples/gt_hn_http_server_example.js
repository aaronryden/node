'use strict';
// ---------------------------------------------------------------------------
// gt_hn_http_server_example.js
//
// A green-threads-powered HTTP server for Hacker News. The embedding event
// loop serves plain node:http requests; EVERY request fans out ONE GREEN
// THREAD PER STORY: each GT owns both of its child fetches (the story's
// target page AND its HN comments page) through the WHATWG `fetch` API,
// parses the HTML IN-BODY down to raw text, and returns plain JSON-safe data
// to the main loop -- which never blocks on any of it.
//
//   GET /            small HTML page (button-driven demo, no external assets)
//   GET /api/top     JSON: top stories, each fetched by its own green thread
//                    ?limit=N (default LIMIT, capped at MAX_LIMIT)
//   GET /health      liveness JSON
//
//   main loop: fetchHome() -> parse story rows (main-thread fetch)
//              for each story: g.spawn(hnStoryWorker, [fetchPage, ...], {})
//   body:      fetchPage arrives ALREADY RESOLVED -- the conduit wrapper turns
//              the {kind:'fn'} RPC marker into a live callable before the body
//              runs (same sanctioned shape as gt_fetch_hn_spider_example.js;
//              see that header for the full WHY -- in-body `fetch` parks on
//              undici internals and the emb Response crosses as an empty
//              shell, so the fetch closure rides as a main-realm marker)
//              article  = await fetchPage(storyUrl)     // GT-owned fetch #1
//              comments = await fetchPage(commentsUrl)  // GT-owned fetch #2
//              return { id, title, article:{...}, comments:{...}, threads }
//
// WHY one-shot-per-story conduit spawns and NOT spawnAll: spawnAll's parallel
// drive services emb RPC on drive-WORKER threads, and a second TLS handshake
// serviced on a DIFFERENT thread trips the root-cert-store cleanup-hook
// assert (crypto_context.cc has_cleanup_hook is thread_local but registered
// per Environment). One-shot spawns keep every RPC TLS handshake on the
// single service thread -- the verified concurrent envelope is 8 bodies x 2
// TLS fetches, so MAX_LIMIT defaults to 8.
//
// GT_SHARED_HEAP self-exec: the green realm (and the `g` shell the bodies
// use) comes up on the shared-heap path, so when GT_SHARED_HEAP is not '1'
// this file re-execs itself once with GT_SHARED_HEAP=1 (and a GT_NUM_WORKERS
// default) BEFORE requiring green_threads -- `node examples/...` just works.
//
// Run:
//   node examples/gt_hn_http_server_example.js
//   # or explicitly:
//   GT_SHARED_HEAP=1 GT_NUM_WORKERS=4 PORT=8123 node examples/gt_hn_http_server_example.js
//
// Env: PORT (8123), LIMIT (5 -- stories per request), MAX_LIMIT (8),
//      MAX_TEXT (4000 -- raw-text cap per fetch in the JSON response),
//      FETCH_TIMEOUT_MS (15000), HOME_TIMEOUT_MS (20000), UA.
//
// Golden-rule compliance: bodies touch plain closure data only (marker
// first, scalars after -- a trailing plain-object arg would be read as
// conduit options), return JSON-safe plain data, never see req/res, and the
// main loop never destructures a green_threads helper into a body closure.
// ---------------------------------------------------------------------------

// Re-exec with the shared-heap green path before anything touches
// green_threads (top-level return is legal in a CJS module; the shell waits
// on the child and forwards signals + exit code).
if (process.env.GT_SHARED_HEAP !== '1') {
  const { spawn } = require('child_process');
  const child = spawn(process.execPath, [__filename], {
    stdio: 'inherit',
    env: {
      ...process.env,
      GT_SHARED_HEAP: '1',
      GT_NUM_WORKERS: process.env.GT_NUM_WORKERS || '4',
    },
  });
  child.on('exit', (code, signal) => {
    if (signal) process.kill(process.pid, signal);
    else process.exit(code === null ? 0 : code);
  });
  for (const sig of ['SIGINT', 'SIGTERM']) {
    process.on(sig, () => child.kill(sig));
  }
  return;
}

const g = require('green_threads');
const http = require('node:http');

const HN_BASE = 'https://news.ycombinator.com';
const PORT = Number(process.env.PORT || 8123);
const LIMIT = Number(process.env.LIMIT || 5);
const MAX_LIMIT = Number(process.env.MAX_LIMIT || 8);
const MAX_TEXT = Number(process.env.MAX_TEXT || 4000);
const FETCH_TIMEOUT_MS = Number(process.env.FETCH_TIMEOUT_MS || 15000);
const HOME_TIMEOUT_MS = Number(process.env.HOME_TIMEOUT_MS || 20000);
const UA =
  process.env.UA ||
  'gt-hn-http-server/1.0 (green-threads example; +https://github.com/nodejs/node)';

const T0 = Date.now();
const log = (line) =>
  process.stderr.write(
    `[srv] t=+${String(Date.now() - T0).padStart(5)}ms ${line}\n`,
  );

// --- the fetch fn-marker (MAIN realm -- where fetch is native) --------------
// Registered once per process as an {kind:'fn'} RPC marker at spawn time;
// the closure runs in the embedding realm, so fetch/AbortSignal here are the
// real main-thread globals. Returns a plain {status, text} object -- the only
// shapes that cross the green boundary faithfully.
const fetchPage = (url) => {
  const fetchThread = g.threadId();
  return fetch(url, {
    headers: { 'user-agent': UA, accept: 'text/html,application/xhtml+xml,*/*' },
    signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
    redirect: 'follow',
  }).then((r) =>
    r.text().then((text) => ({ status: r.status, text, fetchThread })),
  );
};

// --- the green body (one GT per story; both child fetches are GT-owned) ----
// Self-contained: every helper is defined IN-BODY (module-scope
// function-bearing values do not survive the closure lift -- recorded
// Finding in plans/green-threads-fixc-callback-suspension.md F2 STATUS).
// Parsing is string-only -- fetchPage settles to a green-realm string.
async function hnStoryWorker(fetchPage, id, title, url, commentsUrl, maxText) {
  const tBody = g.threadId();

  const decodeEntities = (s) =>
    s.replace(/&(#x?[0-9a-fA-F]+|[a-zA-Z]+);/g, (m, ent) => {
      if (ent === 'amp') return '&';
      if (ent === 'lt') return '<';
      if (ent === 'gt') return '>';
      if (ent === 'quot') return '"';
      if (ent === 'apos') return "'";
      if (ent === 'nbsp') return ' ';
      if (ent[1] === 'x' || ent[1] === 'X') {
        const cp = parseInt(ent.slice(2), 16);
        return Number.isFinite(cp) && cp > 0 && cp <= 0x10ffff
          ? String.fromCodePoint(cp)
          : m;
      }
      if (ent[0] === '#') {
        const cp = parseInt(ent.slice(1), 10);
        return Number.isFinite(cp) && cp > 0 && cp <= 0x10ffff
          ? String.fromCodePoint(cp)
          : m;
      }
      return m;
    });

  const htmlToRawText = (html) => {
    const stripped = html
      .replace(/<script[\s\S]*?<\/script>/gi, ' ')
      .replace(/<style[\s\S]*?<\/style>/gi, ' ')
      .replace(/<!--[\s\S]*?-->/g, ' ')
      .replace(/<[^>]*>/g, ' ');
    return decodeEntities(stripped).replace(/\s+/g, ' ').trim();
  };

  const extractTitle = (html) => {
    const m = html.match(/<title[^>]*>([\s\S]*?)<\/title>/i);
    return m ? decodeEntities(m[1]).replace(/\s+/g, ' ').trim() : '';
  };

  // One GT-owned child fetch: real fetch via the marker, parsed IN-BODY to
  // raw text, capped, timed. Never throws -- a failed fetch settles as an
  // honest error row; Errors round-trip faithfully.
  const fetchOne = async (target) => {
    const t0 = Date.now();
    try {
      const r = await fetchPage(target);
      const html = String((r && r.text) || '');
      const ok = r && r.status >= 200 && r.status < 300;
      return {
        ok,
        status: r ? r.status : 0,
        bytes: html.length,
        title: extractTitle(html),
        rawText: htmlToRawText(html).slice(0, maxText),
        ms: Date.now() - t0,
        error: null,
        fetchThread:
          r && typeof r.fetchThread === 'number' ? r.fetchThread : null,
      };
    } catch (e) {
      return {
        ok: false,
        status: 0,
        bytes: 0,
        title: '',
        rawText: '',
        ms: Date.now() - t0,
        error: String((e && e.message) || e),
        fetchThread: null,
      };
    }
  };

  const article = await fetchOne(url);
  // HN self-posts (Ask HN / Show HN ...) link to their own item page: the
  // story URL and the comments URL are the same document -- fetch once.
  const comments =
    commentsUrl === url
      ? { ...article, reused: true }
      : await fetchOne(commentsUrl);

  return {
    id,
    title,
    url,
    commentsUrl,
    article,
    comments,
    threads: [tBody, g.threadId()],
  };
}

// --- main-thread home page fetch + story-row parse --------------------------
// Story rows (regex verified 2026-12-09 against the live home page in the
// spider example): <tr class="athing submission" id="..."> ... <span
// class="titleline"><a href="...">Title</a>. Relative hrefs (item?id=...)
// resolve against the HN base. Ids are deduped.
const STORY_RE =
  /<tr[^>]*class=["']athing[^"']*["'][^>]*id=["'](\d+)["'][\s\S]*?<span[^>]*class=["']titleline["'][^>]*>\s*<a[^>]*href=["']([^"']+)["'][^>]*>([\s\S]*?)<\/a>/g;

function decodeHomeEntities(s) {
  return s
    .replace(/&amp;/g, '&')
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"')
    .replace(/&#x27;/gi, "'")
    .replace(/&#39;/g, "'")
    .replace(/&nbsp;/g, ' ');
}

async function fetchHome() {
  const r = await fetch(HN_BASE + '/', {
    headers: { 'user-agent': UA },
    signal: AbortSignal.timeout(HOME_TIMEOUT_MS),
    redirect: 'follow',
  });
  if (!r.ok) throw new Error(`HN home fetch failed: HTTP ${r.status}`);
  return r.text();
}

function parseStories(html) {
  const stories = [];
  const seen = new Set();
  let m;
  STORY_RE.lastIndex = 0;
  while ((m = STORY_RE.exec(html)) !== null) {
    const id = m[1];
    if (seen.has(id)) continue;
    seen.add(id);
    const href = m[2];
    const url = /^https?:\/\//i.test(href)
      ? href
      : new URL(href, HN_BASE + '/').href;
    stories.push({
      id,
      title: decodeHomeEntities(m[3]).replace(/\s+/g, ' ').trim(),
      url,
      commentsUrl: `${HN_BASE}/item?id=${id}`,
    });
  }
  return stories;
}

// --- fan-out: one live GT per story -----------------------------------------
// One-shot conduit spawn per story (verified envelope: <= MAX_LIMIT bodies,
// each with 2 TLS fetches, all RPC handshakes on the single service thread).
// A spawn rejection settles as an honest error row -- Promise.all never
// rejects the request over one bad story.
function spawnStory(story) {
  const { promise } = g.spawn(
    hnStoryWorker,
    // Marker FIRST, scalars after: a trailing plain-object arg would be read
    // as conduit options.
    [fetchPage, story.id, story.title, story.url, story.commentsUrl, MAX_TEXT],
    {},
  );
  return promise.then(
    (row) => row,
    (e) => ({
      id: story.id,
      title: story.title,
      url: story.url,
      commentsUrl: story.commentsUrl,
      spawnError: String((e && e.message) || e),
    }),
  );
}

// --- thread labeling (first-seen raw hash -> w0, w1, ...) -------------------
const threadLabels = new Map();
const labelOf = (tid) => {
  if (typeof tid !== 'number') return '?';
  if (!threadLabels.has(tid)) threadLabels.set(tid, `w${threadLabels.size}`);
  return threadLabels.get(tid);
};

// --- HTTP plumbing -----------------------------------------------------------
function sendJson(res, status, obj) {
  if (res.writableEnded || res.destroyed) return;
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
    'cache-control': 'no-store',
  });
  res.end(body);
}

const PAGE_HTML = `<!doctype html>
<html><head><meta charset="utf-8">
<title>Green Threads &times; Hacker News</title>
<style>
  body { font: 14px/1.5 system-ui, sans-serif; margin: 2rem; max-width: 64rem; }
  pre { background: #f6f8fa; padding: 1rem; overflow: auto; max-height: 70vh; }
  button { font: inherit; padding: 0.4rem 1rem; }
  .dim { color: #57606a; }
</style></head>
<body>
<h1>Green Threads &times; Hacker News</h1>
<p class="dim">Every request spawns one green thread per story. Each GT fetches
its article + comments page through the fetch RPC marker and parses the HTML
in-body; the HTTP event loop never blocks. Endpoints:
<code>/api/top?limit=N</code>, <code>/health</code>.</p>
<p><button id="b">GET /api/top?limit=5</button> <span id="s" class="dim"></span></p>
<pre id="out">(click the button)</pre>
<script>
var b = document.getElementById('b'), s = document.getElementById('s'),
    o = document.getElementById('out');
b.onclick = function () {
  s.textContent = 'loading...';
  fetch('/api/top?limit=5')
    .then(function (r) { return r.json(); })
    .then(function (j) {
      s.textContent = 'server ' + j.ms + 'ms | overlap x' + j.totals.overlap +
        ' | ' + j.totals.fetchesOk + '/' + j.totals.fetches + ' fetches ok | ' +
        'body threads ' + Object.keys(j.threadHistogram.bodies).join(',');
      o.textContent = JSON.stringify(j, null, 2);
    })
    .catch(function (e) { s.textContent = 'error: ' + e; });
};
</script>
</body></html>
`;

async function handleTop(searchParams, res) {
  const t0 = Date.now();
  const raw = Number(searchParams.get('limit'));
  const limit = Math.min(
    Math.max(Number.isFinite(raw) && raw > 0 ? raw : LIMIT, 1),
    MAX_LIMIT,
  );

  const home = await fetchHome();
  const stories = parseStories(home).slice(0, limit);

  const fanoutStart = Date.now();
  const rows = await Promise.all(stories.map(spawnStory));
  const fanoutMs = Date.now() - fanoutStart;

  // Totals + thread histograms -- the parallelism, shown not assumed.
  const bodyThreads = {};
  const fetchThreads = {};
  let fetchesOk = 0;
  let fetches = 0;
  let busyMs = 0;
  for (const row of rows) {
    if (row.spawnError) continue;
    const t0b = Array.isArray(row.threads) ? row.threads[0] : null;
    if (typeof t0b === 'number') {
      const l = labelOf(t0b);
      bodyThreads[l] = (bodyThreads[l] || 0) + 1;
    }
    for (const part of [row.article, row.comments]) {
      fetches += part.reused ? 0 : 1;
      if (part.ok) fetchesOk += 1;
      busyMs += part.ms;
      if (typeof part.fetchThread === 'number') {
        const l = labelOf(part.fetchThread);
        fetchThreads[l] = (fetchThreads[l] || 0) + 1;
      }
    }
  }

  const payload = {
    ok: true,
    ms: Date.now() - t0,
    limit,
    stories: rows,
    totals: {
      bodies: rows.length,
      settled: rows.filter((r) => !r.spawnError).length,
      fetches,
      fetchesOk,
      busyMs,
      fanoutMs,
      overlap: fanoutMs > 0 ? Number((busyMs / fanoutMs).toFixed(1)) : 0,
    },
    threadHistogram: { bodies: bodyThreads, fetchService: fetchThreads },
  };
  sendJson(res, 200, payload);
  log(
    `GET /api/top?limit=${limit} -> 200 in ${payload.ms}ms ` +
      `(bodies=${payload.totals.settled}/${payload.totals.bodies}, ` +
      `fetchesOk=${fetchesOk}/${fetches}, overlap x${payload.totals.overlap}, ` +
      `bodyThreads=${Object.keys(bodyThreads).join(',') || '-'}, ` +
      `fetchService=${Object.keys(fetchThreads).join(',') || '-'})`,
  );
}

const server = http.createServer((req, res) => {
  let url;
  try {
    url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  } catch (_) {
    sendJson(res, 400, { ok: false, error: 'malformed request URL' });
    return;
  }
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    sendJson(res, 405, { ok: false, error: 'method not allowed' });
    return;
  }
  if (url.pathname === '/health') {
    sendJson(res, 200, { ok: true, uptimeMs: Date.now() - T0 });
    return;
  }
  if (url.pathname === '/') {
    if (res.writableEnded || res.destroyed) return;
    res.writeHead(200, {
      'content-type': 'text/html; charset=utf-8',
      'content-length': Buffer.byteLength(PAGE_HTML),
      'cache-control': 'no-store',
    });
    res.end(PAGE_HTML);
    return;
  }
  if (url.pathname === '/api/top') {
    handleTop(url.searchParams, res).catch((e) => {
      sendJson(res, 502, {
        ok: false,
        error: String((e && e.message) || e),
      });
      log(`GET ${url.pathname} -> 502 (${(e && e.message) || e})`);
    });
    return;
  }
  sendJson(res, 404, { ok: false, error: 'not found' });
});

server.listen(PORT, () => {
  log(
    `[cfg] PORT=${PORT} LIMIT=${LIMIT} MAX_LIMIT=${MAX_LIMIT} ` +
      `MAX_TEXT=${MAX_TEXT} FETCH_TIMEOUT_MS=${FETCH_TIMEOUT_MS} ` +
      `GT_SHARED_HEAP=${process.env.GT_SHARED_HEAP} ` +
      `GT_NUM_WORKERS=${process.env.GT_NUM_WORKERS || '(native default)'}`,
  );
  log(
    `green-threads HN server listening on http://127.0.0.1:${PORT} ` +
      `(GET / , /api/top?limit=N , /health)`,
  );
});

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => {
    log(`${sig} -- closing`);
    server.close(() => process.exit(0));
    // Conduits destroy-on-settle, so nothing should outlive a request; this
    // is the honest backstop if a socket lingers.
    setTimeout(() => process.exit(0), 2000).unref();
  });
}