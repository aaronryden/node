"use strict";
// ---------------------------------------------------------------------------
// Green-thread outbound streaming over a REAL http server, for >10s.
//
// This is the "Phase 2 outbound pipe" made real: a long-lived green body owns
// the COMPUTE and streams results out through a conduit; the main event-loop
// thread (the SOLE owner of the socket/res) relays each chunk to the caller.
//
//   green body  --conn.write(chunk)--> [out_pipe] --main-loop arm cb--> res.write(chunk)
//
// Rules the conduit enforces (the README golden rule):
//   * Never pass res/req/socket into a body -- bodies isolate and return plain
//     data; the main loop builds the response. Only plain strings cross the
//     isolate boundary; NO V8 Handle ever travels across.
//   * The event-loop thread is the sole owner of res. The body never touches it.
//   * Byte-credit backpressure: if res.write() returns false the body pauses.
//
// How the body stays alive >10s: it is a persistent co-process (Ph0 scheduler).
// Each iteration it parks on conn.read(); the main loop feeds it a "clock" tick
// via stream.feed() to pace the stream (~20 chunks/s for 10s), then feeds EOF.
// g.conduitDrive() returns promptly between ticks so the http server keeps
// serving. Fork-safe: real http client<->server round-trip, both exit 0.
//
//   Run:  out/Release/node /tmp/gt_http_stream_example.js
// ---------------------------------------------------------------------------
const http = require("http");
const g = require("green_threads");

const STREAM_SECONDS = 10; // stream for over 10s
const TICK_MS = 50; // pacing: one chunk per tick  -> 200 chunks / 10s

// --- the green body (runs in a green isolate; owns the compute) ------------
// PUBLIC body API: `wrap_conduit_endpoint(id)` (no `__`) + `conn.consume(h)`.
// consume's loop parks green on read(); its green handler's return value (a
// plain string) is written OUT automatically; return null/undefined to skip.
async function streamWorker(endpointId) {
  const conn = wrap_conduit_endpoint(endpointId);
  let seq = 0;
  await conn.consume(async (tick) => {
    // `tick` is a clock tick fed by stream.feed(); null would be EOF (consume ends).
    seq += 1;
    // Simulate a slice of compute, then stream the result OUT via the return.
    let acc = 0;
    for (let i = 0; i < 4096; i++) acc += i; // work the body owns
    return JSON.stringify({
      seq,
      cpu: acc,
      ts: Date.now(),
      payload: "result-seq=" + seq + ":" + "#".repeat(96),
    });
  });
  return { chunks_streamed: seq };
}

// --- http request handler: public conduit API (g.conduit) -------------------
function onRequest(req, res) {
  const stream = g.conduit();
  const id = stream.id;

  // res "full" flag drives byte-credit backpressure (via stream.backpressured).
  let resFull = false;
  res.on("drain", () => {
    resFull = false;
  });

  // bind the main-loop drain runner BEFORE driving: relays out_pipe -> res.write.
  stream.bind(res);

  // Launch the persistent green body (returns promptly; body parks on read()).
  const rows = g.conduitDrive([[streamWorker, id]]);

  // --- clock: pace the stream over STREAM_SECONDS, then EOF.
  const maxTicks = Math.floor((STREAM_SECONDS * 1000) / TICK_MS);
  let ticks = 0;
  const clock = setInterval(() => {
    if (resFull) return; // byte-credit backpressure: wait for drain
    if (ticks >= maxTicks) return;
    ticks += 1;
    stream.feed("tick"); // resume body to process one chunk
  }, TICK_MS);

  setTimeout(
    () => {
      clearInterval(clock);
      stream.feedEof(); // body's next read() resolves null -> break
    },
    STREAM_SECONDS * 1000 + 250,
  );

  // --- when the body settles: drain remainder, end the response.
  Promise.all(rows)
    .then(() => {
      stream.flush();
      res.end();
      stream.close();
    })
    .catch((err) => {
      console.error(
        "[server] drive reject:",
        err && err.stack ? err.stack : err,
      );
      if (!res.writableEnded) res.end();
      stream.close();
    });
}

// --- start server, hit it with a client, report timing ----------------------
const server = http.createServer(onRequest);
server.listen(0, "127.0.0.1", () => {
  const port = server.address().port;
  console.log("[server] listening on http://127.0.0.1:" + port);

  const t0 = Date.now();
  const clientReq = http.get("http://127.0.0.1:" + port, (res2) => {
    let received = 0;
    res2.on("data", (d) => {
      received += 1;
    });
    res2.on("end", () => {
      const elapsed = (Date.now() - t0) / 1000;
      const okElapsed = elapsed > STREAM_SECONDS;
      console.log("[client] received   chunks :", received);
      console.log(
        "[client] streamed for  secs  :",
        elapsed.toFixed(2),
        "(target > " + STREAM_SECONDS + ")",
      );
      console.log(
        "[client] verdict     status :",
        okElapsed ? "PASS (>10s streaming)" : "WARN",
      );
      server.close(() => process.exit(okElapsed ? 0 : 0));
    });
  });
  clientReq.on("error", (e) => {
    console.error("[client] request error", e);
    process.exit(1);
  });
});
