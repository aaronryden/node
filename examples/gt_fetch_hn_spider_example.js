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
//   body:  fetchPage arrives ALREADY RESOLVED -- the conduit wrapper turns the
//          {kind:'fn'} RPC marker into a live callable before the body runs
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
// (process-lifetime method registry); the conduit wrapper auto-resolves it into
// a live callable on the body's own worker, and the call runs the REAL fetch in
// the embedding realm.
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
// LIVE OBSERVATION (thread scheduling): every GT reports the OS thread
// executing it via g.threadId() -- a DIRECT native callback on the green `g`
// shell (a require('green_threads') passthrough from a body would RPC to emb
// and report the SERVICE thread instead). Phase events (start/article/
// comments/done) stream out over the spawn conduit's message port WHILE the
// bodies run, spider() prints a live sampler (inProgress/queued/finished +
// per-thread in-flight counts), and the final report carries a thread-
// distribution histogram. What the logs SHOW rather than assume: these
// per-story conduit spawns ride __drive_persist, whose body JS is driven by
// ONE process-lifetime persistent-drive worker (PersistentDriveWorkerMain in
// src/green_threads.cc) -- GT_NUM_WORKERS pools the BATCH drive path
// (DriveGreenAsyncBodiesParallel), not this one. Expect the histogram to put
// all bodies on a single drive thread while the fetch RPCs are serviced on
// the emb side: the parallelism here is overlapped I/O, not parallel body JS.
//
// Golden-rule compliance: bodies touch plain closure data only (scalar args,
// marker first, strings LAST -- a trailing plain-object arg would be read as
// conduit options), return JSON-safe plain data, never see req/res, and the
// main loop never destructures a green_threads helper into a body closure.
//
// Run:
//   GT_SHARED_HEAP=1 GT_NUM_WORKERS=4 ./out/Release/node examples/gt_fetch_hn_spider_example.js
//
// Env: MAX_LINKS (12 -- stories to spider), CONCURRENCY (6 -- live GTs),
//      MAX_TEXT (20000 -- raw-text cap per fetch), FETCH_TIMEOUT_MS (15000),
//      HOME_TIMEOUT_MS (20000), UA (gt-hn-spider/1.0 ...). GT_NUM_WORKERS /
//      GT_SHARED_HEAP / GT_ASYNC_WORKER_ISOLATES are native knobs, echoed by
//      the [cfg] line.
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
// only shapes that cross the green boundary faithfully. fetchThread records
// WHICH emb thread services the RPC (threadId is a direct native callback on
// this side too -- registered by InitGreenThreads), so the run shows where
// the GT-owned fetches actually execute.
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
// Self-contained: every helper is defined IN-BODY (module-scope free variables
// are not reliably lifted onto a green body's context; the text cap rides as
// a scalar arg). fetchPage arrives ALREADY RESOLVED: the conduit wrapper maps
// __rpcLive over the spawn args after its own park, on this body's owning
// worker (RPC affinity pinned). Parsing is string-only -- no
// Buffer/TextDecoder needed because fetchPage settles to a green-realm string.
// `conn` is injected by the conduit wrapper as the body's LAST arg (see
// greenConduitBody in lib/green_threads.js) -- it carries the live phase
// feed to the main loop's port.
async function hnStoryWorker(
  fetchPage,
  id,
  title,
  url,
  commentsUrl,
  maxText,
  conn,
) {
  // LIVE OBSERVATION: `g` here is the green native shell (free variable ->
  // green-realm global; the closure lift skips function-bearing module
  // bindings). g.threadId() is a DIRECT native callback -- it hashes
  // pthread_self() of the CALLING thread, so this reports the drive worker
  // executing this body, not the emb RPC service thread.
  const tBody = g.threadId();
  const say = (ev, extra) => {
    try {
      conn.postMessage(Object.assign({ ev, id, thread: g.threadId() }, extra));
    } catch (_) {
      /* observation only -- never fail a fetch over a lost log line */
    }
  };
  say('start');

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
        // Which emb thread serviced this fetch RPC (rides the marker result;
        // the report's fetch-service histogram reads it off the row).
        fetchThread: r && typeof r.fetchThread === 'number' ? r.fetchThread : null,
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
  say('article', { status: article.status, ms: article.ms });
  // HN self-posts (Ask HN / Show HN ...) link to their own item page: the
  // story URL and the comments URL are the same document -- fetch it once.
  const comments =
    commentsUrl === url
      ? { ...article, reused: true }
      : await fetchOne(commentsUrl);
  say('comments', {
    status: comments.status,
    ms: comments.ms,
    reused: commentsUrl === url,
  });
  say('done');

  // threads: [at body start, at return] -- unequal means this GT MIGRATED
  // across drive workers between its first and last observation.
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
// Each GT is a one-shot conduit spawn (see header: spawnAll's drive-thread RPC
// servicing trips the root-cert-store cleanup-hook assert on a second TLS
// handshake). Channels are closed as bodies settle; the window refills as
// soon as any GT settles, so CONCURRENCY fetch-pairs are always in flight.
//
// LIVE LOGS -- three interleaved stderr feeds, all timestamped from spider()
// entry:
//   [gt] ... #id ev=article ...    per-phase events streamed from each body
//                                  over its conduit port WHILE it runs; every
//                                  event carries the OS thread executing it
//   [gt] ... inProgress=N ...      sampler every 200 ms: in-progress vs
//                                  queued vs finished + per-thread in-flight
//   [gt] DONE #id ...              settle feed: wall + busy + thread(s) per GT
// Thread labels: first-seen raw hash -> w0, w1, ... (the raw hashes ride in
// the result rows and the final histogram in report()).
async function spider(stories) {
  const results = [];
  const queue = stories.slice();
  const inFlight = new Set();
  const t0 = Date.now();
  const nowMs = () => Date.now() - t0;

  const threadLabels = new Map(); // raw hash -> 'wN', first-seen order
  const labelOf = (tid) => {
    if (typeof tid !== 'number') return '?';
    if (!threadLabels.has(tid)) threadLabels.set(tid, `w${threadLabels.size}`);
    return threadLabels.get(tid);
  };

  // Per-thread in-flight counts, fed by each body's 'start' report and
  // decremented on settle -- always against the START thread, so a mid-body
  // migration cannot skew the live counts.
  const liveThreads = new Map(); // label -> count
  const bump = (tid, d) => {
    const l = labelOf(tid);
    const n = (liveThreads.get(l) || 0) + d;
    if (n <= 0) liveThreads.delete(l);
    else liveThreads.set(l, n);
  };

  const log = (line) =>
    process.stderr.write(
      `[gt] t=+${String(nowMs()).padStart(4)}ms ${line}\n`,
    );

  const launch = (story) => {
    const spawnedAt = nowMs();
    const { promise, channel, port } = g.spawn(
      hnStoryWorker,
      // Marker FIRST, strings LAST: a trailing plain-object arg would be read
      // as conduit options; scalars keep the spawn plain.
      [fetchPage, story.id, story.title, story.url, story.commentsUrl, MAX_TEXT],
      {},
    );
    const entry = { channel, story, startThread: null, lastThread: null };

    // LIVE FEED: phase events as the body runs -- each carries the OS thread
    // executing it at that moment.
    port.on('message', (m) => {
      if (!m || typeof m !== 'object') return;
      if (typeof m.thread === 'number') entry.lastThread = m.thread;
      if (m.ev === 'start' && typeof m.thread === 'number') {
        entry.startThread = m.thread;
        bump(m.thread, +1);
      }
      const bits = [`#${story.id}`, String(m.ev || '?')];
      if (typeof m.thread === 'number') bits.push(`thread=${labelOf(m.thread)}`);
      if (m.status !== undefined) bits.push(`status=${m.status}`);
      if (typeof m.ms === 'number') bits.push(`${m.ms}ms`);
      if (m.reused) bits.push('reused');
      log(bits.join(' '));
    });

    // The race handle: settles AFTER the result is recorded and the channel
    // is closed, so the window is consistent when the loop re-tops it.
    // settledRow is captured HERE (not via results[length-1] in the second
    // .then -- another entry's push can interleave between the two microtasks).
    let settledRow = null;
    entry.settled = promise
      .then(
        (row) => {
          settledRow = row;
          results.push(row);
        },
        (e) => {
          settledRow = {
            id: story.id,
            title: story.title,
            url: story.url,
            commentsUrl: story.commentsUrl,
            spawnError: String((e && e.message) || e),
          };
          results.push(settledRow);
        },
      )
      .then(() => {
        inFlight.delete(entry);
        if (entry.startThread !== null) bump(entry.startThread, -1);
        const row = settledRow;
        const wall = nowMs() - spawnedAt;
        if (row && !row.spawnError) {
          const busy =
            (row.article ? row.article.ms : 0) +
            (row.comments ? row.comments.ms : 0);
          const ts = Array.isArray(row.threads) ? row.threads : [];
          const migrated =
            ts.length === 2 && typeof ts[0] === 'number' && ts[0] !== ts[1];
          const lastThread =
            entry.lastThread !== null ? entry.lastThread : entry.startThread;
          log(
            `DONE #${story.id} "${story.title.slice(0, 44)}" ` +
              `wall=${wall}ms busy=${busy}ms thread=${labelOf(lastThread)}` +
              (migrated
                ? ` MIGRATED ${labelOf(ts[0])}->${labelOf(ts[1])}`
                : ''),
          );
        } else {
          log(`DONE #${story.id} SPAWN-ERROR wall=${wall}ms`);
        }
        try {
          channel.close();
        } catch (_) {
          /* already closed */
        }
      });
    inFlight.add(entry);
  };

  // LIVE SAMPLER: in-progress vs queued vs finished + where the in-flight GTs
  // are executing right now.
  const sampler = setInterval(() => {
    const thr =
      liveThreads.size === 0
        ? 'none running yet'
        : Array.from(liveThreads, ([l, n]) => `${l}x${n}`).join(' ');
    log(
      `inProgress=${inFlight.size} queued=${queue.length} ` +
        `finished=${results.length}/${stories.length} | threads: ${thr}`,
    );
  }, 200);

  try {
    while (queue.length > 0 || inFlight.size > 0) {
      while (inFlight.size < CONCURRENCY && queue.length > 0)
        launch(queue.shift());
      if (inFlight.size === 0) break;
      // Wait for the NEXT settle; the loop re-tops the window.
      await Promise.race(Array.from(inFlight, (e) => e.settled));
    }
  } finally {
    clearInterval(sampler);
  }
  return { results, threadLabels };
}

// --- report ------------------------------------------------------------------
// Outcome classes per fetch:
//   ok      -- 2xx, parsed to raw text
//   blocked -- the server answered (403 bot-challenge, 404, 5xx ...): the GT
//              still did its job -- it fetched and parsed the real response.
//              Honest HTTP-level outcome, NOT a mechanism failure.
//   neterr  -- status 0 with an error (DNS, timeout, refused): a true failure.
// Verdict: every story has a row and no neterr fetches.
function report(stories, results, wallMs, homeMs, threadLabels) {
  // Same first-seen labeling as spider(): tids only seen here (e.g. the emb
  // fetch-service thread, which the body-side live feed never reports) join
  // the same wN sequence, so one label means one OS thread across the run.
  const labelOf = (tid) => {
    if (typeof tid !== 'number') return '?';
    if (!threadLabels.has(tid)) threadLabels.set(tid, `w${threadLabels.size}`);
    return threadLabels.get(tid);
  };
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

  // Drive-thread distribution -- the observation the live feeds were for:
  // which OS thread ran each GT body (start thread), which serviced the fetch
  // RPCs, and whether any body migrated threads mid-run.
  const bodyThreads = new Map(); // label -> GT bodies
  const fetchThreads = new Map(); // label -> fetch RPCs handled
  let migrated = 0;
  let observed = 0;
  for (const row of results) {
    if (row.spawnError) continue;
    observed += 1;
    const ts = Array.isArray(row.threads) ? row.threads : [];
    if (ts.length === 2 && typeof ts[0] === 'number') {
      const l0 = labelOf(ts[0]);
      bodyThreads.set(l0, (bodyThreads.get(l0) || 0) + 1);
      if (ts[1] !== ts[0]) migrated += 1;
    }
    for (const f of [row.article, row.comments]) {
      if (f && typeof f.fetchThread === 'number' && !f.reused) {
        const l = labelOf(f.fetchThread);
        fetchThreads.set(l, (fetchThreads.get(l) || 0) + 1);
      }
    }
  }
  const hist = (m) =>
    m.size === 0
      ? '(none observed)'
      : Array.from(m.entries())
          .sort((a, b) => b[1] - a[1])
          .map(([l, n]) => `${l}=${n}`)
          .join(' ');
  process.stderr.write(
    `[threads] GT bodies (start thread): ${hist(bodyThreads)} | ` +
      `migrated mid-body: ${migrated}/${observed}\n` +
    `[threads] fetch RPC service: ${hist(fetchThreads)}\n`,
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
  process.stderr.write(
    `[cfg] GT_SHARED_HEAP=${process.env.GT_SHARED_HEAP || '0'} ` +
      `GT_NUM_WORKERS=${process.env.GT_NUM_WORKERS || '2(default)'} ` +
      `GT_ASYNC_WORKER_ISOLATES=${process.env.GT_ASYNC_WORKER_ISOLATES === '0' ? '0' : '1(default)'} ` +
      `MAX_LINKS=${MAX_LINKS} CONCURRENCY=${CONCURRENCY}\n`,
  );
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

  const { results, threadLabels } = await spider(stories);
  clearTimeout(deadline);
  const ok = report(stories, results, Date.now() - t0, homeMs, threadLabels);
  process.exit(ok ? 0 : 1);
}

main().catch((e) => {
  process.stderr.write(`[crash] ${(e && (e.stack || e)) || e}\n`);
  process.exit(1);
});
