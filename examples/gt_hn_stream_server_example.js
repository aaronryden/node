'use strict';
// gt_hn_stream_server_example.js -- streaming green-threads HTTP server for HN.
//
// Each request fans out one green thread per story; each GT fetches its
// article + comments through the main-realm fetch marker and parses the HTML
// in-body. Streaming NDJSON: a meta row, story rows as GTs settle, summary.
//
//   GET /health           liveness JSON
//   GET /api/top?limit=N  streaming NDJSON (LIMIT default 5, MAX_LIMIT cap 8)
//
// Run: GT_NUM_WORKERS=4 out/Release/node examples/gt_hn_stream_server_example.js
// Env: PORT (8127), LIMIT, MAX_LIMIT, MAX_TEXT (2000), FETCH_TIMEOUT_MS, UA,
//      GT_LOG (1 = timestamped event log on stderr).

const g = require('green_threads');
const http = require('node:http');
const { decodeEntities } = require('./gt_hn_stream_server_utils');

const HN_BASE = 'https://news.ycombinator.com';
const PORT = Number(process.env.PORT || 8127);
const LIMIT = Number(process.env.LIMIT || 5);
const MAX_LIMIT = Number(process.env.MAX_LIMIT || 8);
const MAX_TEXT = Number(process.env.MAX_TEXT || 2000);
const FETCH_TIMEOUT_MS = Number(process.env.FETCH_TIMEOUT_MS || 15000);
const UA =
  process.env.UA || 'gt-hn-stream-server/1.0 (+https://github.com/nodejs/node)';

// GT_LOG=1: timestamped event log on stderr. logEvent rides into bodies as a
// {kind:'fn'} marker, so every event is stamped on the main realm -- one clock.
const LOG = process.env.GT_LOG === '1';
const T0 = Date.now();
const logEvent = (evt) => {
  if (LOG) process.stderr.write('[+' + (Date.now() - T0) + 'ms] ' + evt + '\n');
};

// Main-realm fetch marker -- rides into the body as a {kind:'fn'} closure.
const fetchPage = (url) =>
  fetch(url, {
    headers: { 'user-agent': UA },
    signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
  }).then((r) => r.text().then((text) => ({ status: r.status, text })));

// One GT per story. HTML helpers required IN-BODY from the sibling utils
// module (the require lives in the worker -- module-scope bindings don't
// survive the lift). Spawn args: markers first, scalars after.
async function storyWorker(logEvent, fetchPage, logOn, id, title, url, commentsUrl, maxText) {
  const startedAt = Date.now();
  const { toRawText, extractTitle } = require('./gt_hn_stream_server_utils');
  const log = logOn ? (evt) => logEvent(id + ' ' + evt) : () => {};

  log('start');

  // Fetch one page and parse it into { title, text }; never throws -- a
  // failed fetch returns { ok: false, error }.
  const fetchAndParse = async (url, label) => {
    const t0 = Date.now();
    try {
      log('before fetch ' + label);
      const r = await fetchPage(url);
      log('fetch done ' + label + ' ' + r.status + ' ' + (Date.now() - t0) + 'ms');
      const html = String((r && r.text) || '');
      log('extract start ' + label);
      return {
        status: r.status,
        ok: r.status >= 200 && r.status < 300,
        title: extractTitle(html),
        text: toRawText(html).slice(0, maxText),
        ms: Date.now() - t0,
      };
    } catch (e) {
      log('fetch failed ' + label + ' ' + String((e && e.message) || e));
      return {
        status: 0,
        ok: false,
        title: '',
        text: '',
        ms: Date.now() - t0,
        error: String((e && e.message) || e),
      };
    }
  };

  const article = await fetchAndParse(url, 'article');
  // HN self-posts (Ask/Show HN) link to their own item page -- fetch once.
  const comments =
    commentsUrl === url
      ? { ...article, reused: true }
      : await fetchAndParse(commentsUrl, 'comments');

  log('finish ' + (Date.now() - startedAt) + 'ms');
  return {
    id,
    title,
    url,
    article,
    comments,
    thread: g.threadId(),
    startedAt,
    finishedAt: Date.now(),
  };
}

const STORY_RE =
  /<tr[^>]*class=["']athing[^"']*["'][^>]*id=["'](\d+)["'][\s\S]*?<span[^>]*class=["']titleline["'][^>]*>\s*<a[^>]*href=["']([^"']+)["'][^>]*>([\s\S]*?)<\/a>/g;

async function fetchStories(limit) {
  const r = await fetch(HN_BASE + '/', {
    headers: { 'user-agent': UA },
    signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
  });
  if (!r.ok) throw new Error(`HN home fetch failed: HTTP ${r.status}`);
  const html = await r.text();
  const stories = [];
  const seen = new Set();
  let m;
  STORY_RE.lastIndex = 0;
  while ((m = STORY_RE.exec(html)) !== null && stories.length < limit) {
    if (seen.has(m[1])) continue;
    seen.add(m[1]);
    stories.push({
      id: m[1],
      title: decodeEntities(m[3]).replace(/\s+/g, ' ').trim(),
      url: /^https?:\/\//i.test(m[2]) ? m[2] : new URL(m[2], HN_BASE + '/').href,
      commentsUrl: `${HN_BASE}/item?id=${m[1]}`,
    });
  }
  if (stories.length === 0) throw new Error('no stories parsed from HN home');
  return stories;
}

function sendJson(res, status, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
    'cache-control': 'no-store',
  });
  res.end(body);
}

async function handleTop(searchParams, res) {
  const raw = Number(searchParams.get('limit'));
  const limit = Math.min(
    Math.max(Number.isFinite(raw) && raw > 0 ? raw : LIMIT, 1),
    MAX_LIMIT,
  );
  const stories = await fetchStories(limit); // throws -> 502 before headers

  const send = (row) => {
    logEvent('row sent ' + (row.id || row.type));
    if (!res.writableEnded && !res.destroyed)
      res.write(JSON.stringify(row) + '\n');
  };
  res.writeHead(200, {
    'content-type': 'application/x-ndjson; charset=utf-8',
    'cache-control': 'no-store',
  });
  send({
    type: 'meta',
    limit,
    stories: stories.map(({ id, title, url }) => ({ id, title, url })),
  });

  const t0 = Date.now();
  const threads = [];
  let ok = 0;
  await Promise.all(
    stories.map((s) => {
      const { promise } = g.spawn(
        storyWorker,
        [logEvent, fetchPage, LOG, s.id, s.title, s.url, s.commentsUrl, MAX_TEXT],
        {},
      );
      return promise.then(
        (row) => {
          ok += 1;
          threads.push(row.thread);
          const { startedAt, finishedAt, ...rest } = row;
          send({
            type: 'story',
            ...rest,
            startedMs: startedAt - t0,
            finishedMs: finishedAt - t0,
          });
        },
        (e) =>
          send({
            type: 'story',
            id: s.id,
            title: s.title,
            error: String((e && e.message) || e),
          }),
      );
    }),
  );

  const bodyThreads = {};
  for (const t of threads) bodyThreads[t] = (bodyThreads[t] || 0) + 1;
  send({
    type: 'summary',
    ms: Date.now() - t0,
    stories: stories.length,
    ok,
    bodyThreads,
  });
  res.end();
}

const server = http.createServer((req, res) => {
  let url;
  try {
    url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  } catch {
    return sendJson(res, 400, { error: 'malformed request URL' });
  }
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    return sendJson(res, 405, { error: 'method not allowed' });
  }
  if (url.pathname === '/health') return sendJson(res, 200, { ok: true });
  if (url.pathname === '/api/top') {
    handleTop(url.searchParams, res).catch((e) => {
      const msg = String((e && e.message) || e);
      if (res.headersSent) {
        if (!res.writableEnded && !res.destroyed)
          res.write(JSON.stringify({ type: 'error', error: msg }) + '\n');
        res.end();
        return;
      }
      sendJson(res, 502, { error: msg });
    });
    return;
  }
  sendJson(res, 404, { error: 'not found' });
});

server.listen(PORT, '127.0.0.1', () => {
  process.stderr.write(
    `[srv] http://127.0.0.1:${PORT} -- curl -N 'http://127.0.0.1:${PORT}/api/top?limit=4' ` +
      `(PORT=${PORT} LIMIT=${LIMIT} MAX_LIMIT=${MAX_LIMIT} MAX_TEXT=${MAX_TEXT})\n`,
  );
});

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => {
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(0), 2000).unref();
  });
}
