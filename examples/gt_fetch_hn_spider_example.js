'use strict';
// ---------------------------------------------------------------------------
// gt_fetch_hn_spider_example.js
//
// Green-threads fetch spider: the main loop fetches the Hacker News home page
// once, then spawns ONE GREEN THREAD PER STORY. Each green thread owns both of
// its child HTTP fetches (the story's target page AND its HN comments page)
// through the WHATWG `fetch` API, parses the HTML IN-BODY down to raw text,
// and returns plain data to the main loop.
//
//   main:  fetch(home) -> parse story rows
//          for each story: g.spawn(hnStoryWorker, [fetchPage, ...], {})
//   body:  fetchPage = __rpcLive(fetchPageMarker)   // {kind:'fn'} RPC marker
//          article = await fetchPage(storyUrl)      // real fetch, GT-initiated
//          comments = await fetchPage(commentsUrl)  // GT-owned child fetch #2
//          return { id, title, article:{status,text,...}, comments:{...} }
//
// WHY fetch rides as an {kind:'fn'} RPC MARKER (probed + verified 2026-12-09
// against this build): the green realm HAS a global `fetch`, but calling it
// in-body parks on `require('internal/deps/undici/undici')` over the RPC path
// (needs --expose-internals to load at all), and the emb Response it resolves
// crosses the boundary as an EMPTY SHELL -- undici keeps its state in private
// fields, so the descriptor walk sees no own properties and no prototype
// methods survive (res.text is not a function; res.status is undefined).
// The sanctioned shape instead passes a MAIN-THREAD closure as a spawn arg:
// EmbRpcClassifySpawnArg registers any emb function as a {kind:'fn'} marker
// (process-lifetime method registry), the body resolves it with __rpcLive on
// its own worker, and the call runs the REAL fetch in the embedding realm.
// Only the settled result crosses -- a plain {status, text} object and Errors
// both round-trip faithfully (same marker machinery gt_parallel_proxy.js uses
// for http.get). The GT still owns the fetch: it initiates it, awaits it,
// times it, and parses the response in its own isolate -- the HTTP I/O itself
// rides the single RPC service path, exactly like every other in-body I/O
// (fs streams, http.get markers) in this fork.
//
// WHY one-shot g.spawn per story and NOT spawnAll (probed the hard way):
// spawnAll's parallel drive services emb RPC on drive-WORKER threads, and a
// second TLS handshake serviced on a DIFFERENT thread trips a Node assert --
// crypto_context.cc keeps `has_cleanup_hook` thread_local but registers
// CleanupRootCertStore per Environment, so two threads each "ensure" the
// hook and CleanupQueue::Add double-inserts (Assertion failed:
// insertion_info.second == true, in NewRootCertStore under undici connect).
// One-shot spawns keep every RPC TLS handshake on the single service thread:
// 8 concurrent bodies x 2 TLS fetches ran clean at 381 ms wall (fully
// overlapped). GT_NUM_WORKERS does not change this; the drive-thread split
// does.
//
// Golden-rule compliance: bodies touch plain closure data only (scalar args,
// marker first, strings LAST -- a trailing plain-object arg would be read as
// conduit options), return JSON-safe plain data, never see req/res, and the
// main loop never destructures a green_threads helper into a body closure.
//
// Run:
//   GT_SHARED_HEAP=1 ./out/Release/node examples/gt_fetch_hn_spider_example.js
//
// Env: MAX_LINKS (12 -- stories to spider), CONCURRENCY (6 -- live GTs),
//      MAX_TEXT (20000 -- raw-text cap per fetch), FETCH_TIMEOUT_MS (15000),
//      HOME_TIMEOUT_MS (20000), UA (gt-hn-spider/1.0 ...).
// ---------------------------------------------------------------------------

const g = require('green_threads');

const HN_BASE = 'https://news.ycombinator.com';
const MAX_LINKS = Number(process.env.MAX_LINKS || 12);
const CONCURRENCY = Number(process.env.CONCURRENCY || 6);
const MAX_TEXT = Number(process.env.MAX_TEXT || 20000);
const FETCH_TIMEOUT_MS = Number(process.env.FETCH_TIMEOUT_MS || 15000);
const HOME_TIMEOUT_MS = Number(process.env.HOME_TIMEOUT_MS || 20000);
const UA =
  process.env.UA ||
  'gt-hn-spider/1.0 (green-threads example; +https://github.com/nodejs/node)';

// --- the fetch fn-marker (MAIN realm -- where fetch is native) --------------
// Registered once per process as an {kind:'fn'} RPC marker at spawn time; the
// closure itself runs in the embedding realm, so fetch/AbortSignal here are
// the real main-thread globals. Returns a plain {status, text} object -- the
// only shapes that cross the green boundary faithfully.
const fetchPage = (url) =>
  fetch(url, {
    headers: { 'user-agent': UA, accept: 'text/html,application/xhtml+xml,*/*' },
    signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
    redirect: 'follow',
  }).then((r) => r.text().then((text) => ({ status: r.status, text })));

// --- the green body (one GT per story; both child fetches are GT-owned) ----
// Self-contained: every helper is defined IN-BODY (module-scope free variables
// are not reliably lifted onto a green body's context; the text cap rides as
// a scalar arg). fetchPage resolves from the marker on this body's own worker;
// the leading await parks the body until the first drive pass so RPC affinity
// is pinned (gt_parallel_proxy convention). Parsing is string-only -- no
// Buffer/TextDecoder needed because fetchPage settles to a green-realm string.
async function hnStoryWorker(pageMarker, id, title, url, commentsUrl, maxText) {
  const fetchPage = __rpcLive(pageMarker);
  await null;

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
  // raw text, capped, timed. Never throws -- a failed fetch (timeout, DNS,
  // 5xx body) settles as an honest error row; Errors round-trip faithfully.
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
      };
    }
  };

  const article = await fetchOne(url);
  // HN self-posts (Ask HN / Show HN ...) link to their own item page: the
  // story URL and the comments URL are the same document -- fetch it once.
  const comments =
    commentsUrl === url
      ? { ...article, reused: true }
      : await fetchOne(commentsUrl);

  return { id, title, url, commentsUrl, article, comments };
}

// --- main-thread home page fetch + story-row parse --------------------------
// Story rows (verified 2026-12-09 against the live home page):
//   <tr class="athing submission" id="50826306">
//     ... <span class="titleline"><a href="https://...">Title &#x27;text</a>
// Quote style is tolerated both ways; relative hrefs (item?id=...) resolve
// against the HN base. Ids are deduped; the scan stops at MAX_LINKS.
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
    if (stories.length >= MAX_LINKS) break;
  }
  return stories;
}

// --- fan-out: one live GT per story under a sliding concurrency window ------
// Each GT is a one-shot g.spawn (see header: spawnAll's drive-thread RPC
// servicing trips the root-cert-store cleanup-hook assert on a second TLS
// handshake). Channels are closed as bodies settle; the window refills as
// soon as any GT settles, so CONCURRENCY fetch-pairs are always in flight.
async function spider(stories) {
  const results = [];
  const queue = stories.slice();
  const inFlight = new Set();

  const launch = (story) => {
    const { promise, channel } = g.spawn(
      hnStoryWorker,
      // Marker FIRST, strings LAST: a trailing plain-object arg would be read
      // as conduit options; scalars keep the spawn plain.
      [fetchPage, story.id, story.title, story.url, story.commentsUrl, MAX_TEXT],
      {},
    );
    const entry = { channel };
    // The race handle: settles AFTER the result is recorded and the channel
    // is closed, so the window is consistent when the loop re-tops it.
    entry.settled = promise
      .then(
        (row) => {
          results.push(row);
        },
        (e) => {
          results.push({
            id: story.id,
            title: story.title,
            url: story.url,
            commentsUrl: story.commentsUrl,
            spawnError: String((e && e.message) || e),
          });
        },
      )
      .then(() => {
        inFlight.delete(entry);
        try {
          channel.close();
        } catch (_) {
          /* already closed */
        }
      });
    inFlight.add(entry);
  };

  while (queue.length > 0 || inFlight.size > 0) {
    while (inFlight.size < CONCURRENCY && queue.length > 0) launch(queue.shift());
    if (inFlight.size === 0) break;
    // Wait for the NEXT settle; the loop re-tops the window.
    await Promise.race(Array.from(inFlight, (e) => e.settled));
  }
  return results;
}

// --- report ------------------------------------------------------------------
// Outcome classes per fetch:
//   ok      -- 2xx, parsed to raw text
//   blocked -- the server answered (403 bot-challenge, 404, 5xx ...): the GT
//              still did its job -- it fetched and parsed the real response.
//              Honest HTTP-level outcome, NOT a mechanism failure.
//   neterr  -- status 0 with an error (DNS, timeout, refused): a true failure.
// Verdict: every story has a row and no neterr fetches.
function report(stories, results, wallMs, homeMs) {
  process.stderr.write(
    `[home] fetched in ${homeMs} ms | stories parsed=${stories.length} ` +
      `(MAX_LINKS=${MAX_LINKS}) | GTs spawned=${results.length} | wall=${wallMs} ms\n`,
  );
  let okFetches = 0;
  let blockedFetches = 0;
  let netErrFetches = 0;
  let bodyMsSum = 0;
  for (const row of results) {
    if (row.spawnError) {
      netErrFetches += 2;
      process.stderr.write(
        `[#${row.id}] "${row.title}"\n     SPAWN-ERROR ${row.spawnError}\n`,
      );
      continue;
    }
    const a = row.article;
    const c = row.comments;
    bodyMsSum += a.ms + c.ms;
    process.stderr.write(
      `[#${row.id}] "${row.title}"\n` +
        `     article  ${a.status} ${a.bytes}B raw -> ${a.rawText.length}ch text, ${a.ms} ms` +
        (a.error ? ` ERR=${a.error}` : '') +
        `\n     comments ${c.status} ${c.bytes}B raw -> ${c.rawText.length}ch text, ${c.ms} ms` +
        (c.reused ? ' (reused: self-post)' : '') +
        (c.error ? ` ERR=${c.error}` : '') +
        `\n     url=${row.url}\n`,
    );
    process.stderr.write(
      `       text: ${a.rawText.slice(0, 160)}\n` +
        `       cmt:  ${c.rawText.slice(0, 160)}\n`,
    );
    for (const f of [a, c]) {
      if (f.ok) okFetches += 1;
      else if (f.status > 0) blockedFetches += 1;
      else netErrFetches += 1;
    }
  }
  const total = okFetches + blockedFetches + netErrFetches;
  const speedup = wallMs > 0 ? bodyMsSum / wallMs : 0;
  process.stderr.write(
    `[totals] fetches ok=${okFetches} blocked=${blockedFetches} ` +
      `neterr=${netErrFetches}/${total} | ` +
      `GT-busy=${bodyMsSum} ms vs wall=${wallMs} ms (overlap x${speedup.toFixed(1)})\n`,
  );
  const ok =
    results.length === stories.length &&
    stories.length > 0 &&
    netErrFetches === 0;
  process.stderr.write(ok ? 'HN_SPIDER_OK\n' : 'HN_SPIDER_FAIL\n');
  return ok;
}

async function main() {
  const t0 = Date.now();
  const home0 = Date.now();
  const homeHtml = await fetchHome();
  const homeMs = Date.now() - home0;
  const stories = parseStories(homeHtml);
  process.stderr.write(
    `[home] ${homeHtml.length} bytes | ${stories.length} story rows within MAX_LINKS\n`,
  );
  if (stories.length === 0) {
    process.stderr.write('[home] no story rows parsed -- markup changed?\n');
    process.exit(1);
  }

  // Overall watchdog: a wedged GT must fail loudly, not hang the example.
  const deadline = setTimeout(() => {
    process.stderr.write(`[watchdog] spider exceeded 180 s -- exiting\n`);
    process.exit(1);
  }, 180000);

  const results = await spider(stories);
  clearTimeout(deadline);
  const ok = report(stories, results, Date.now() - t0, homeMs);
  process.exit(ok ? 0 : 1);
}

main().catch((e) => {
  process.stderr.write(`[crash] ${(e && (e.stack || e)) || e}\n`);
  process.exit(1);
});
