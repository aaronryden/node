'use strict';
// FILE-ENTRY child harness for the in-body require suite (test/parallel/
// test-green-threads-inbody-require.js). One entry, many modes (argv[2]);
// each mode runs one T-case against the fixtures next to it and prints a
// single JSON line {ok:true, out} or {ok:false, err} on stdout.
//
// Relative specifiers inside green workers resolve against the ENTRY module's
// dir (§3.2 resolution base) -- which is this fixtures dir, so './x' worker
// specifiers land on the fixtures here. T2 (the `node -e` / cwd fallback
// rule) is driven by the parent test directly: it needs mainModule absent,
// which only an eval child provides.
const g = require('green_threads');

async function caseT1(absPath) {
  function worker(abs) {
    const u = require(abs);
    return u.toRawText('<p>hi</p>');
  }
  return g.spawn(worker, absPath);
}

async function caseT3() {
  function worker() {
    const u = require('./inbody_util.js');
    return u.toRawText('<p>hi</p>');
  }
  return g.spawn(worker);
}

async function caseT4() {
  function worker() {
    return require('node:os').platform() + '|' + require('os').platform();
  }
  return g.spawn(worker);
}

async function caseT5() {
  function worker() {
    const u = require('./inbody_util.js');
    return u.platform;
  }
  return g.spawn(worker);
}

async function caseT6() {
  function worker() {
    const u = require('./sub/inbody_util.js');
    return u.nestedMarker;
  }
  return g.spawn(worker);
}

async function caseT7() {
  function worker() {
    const u1 = require('./inbody_util.js');
    const u2 = require('./inbody_util.js');
    return u1 === u2;
  }
  return g.spawn(worker);
}

async function caseT8() {
  function workerA() {
    const u = require('./inbody_util.js');
    return { who: u.threadWho(), self: g.threadId() };
  }
  function workerB() {
    const u = require('./inbody_util.js');
    return { who: u.threadWho(), self: g.threadId() };
  }
  function spinA() {
    return require('./inbody_util_spin.js').spin();
  }
  function spinB() {
    return require('./inbody_util_spin.js').spin();
  }
  const pair = await g.spawnAll([[workerA], [workerB]]);
  const t0 = Date.now();
  await g.spawn(spinA);
  const singleMs = Date.now() - t0;
  const t1 = Date.now();
  await g.spawnAll([[spinA], [spinB]]);
  const concMs = Date.now() - t1;
  return {
    who1: pair[0].who,
    self1: pair[0].self,
    who2: pair[1].who,
    self2: pair[1].self,
    singleMs,
    concMs,
  };
}

async function caseT9() {
  function worker() {
    const a = require('./inbody_cycle_a.js');
    return { name: a.name, bName: a.bName, saw: a.bSawPartialA };
  }
  return g.spawn(worker);
}

async function caseT10() {
  function workerMissing() {
    return require('./no_such_file_inbody_xyz.js');
  }
  function workerSyntax() {
    return require('./inbody_syntax_error.js');
  }
  function workerOk() {
    return require('./inbody_util.js').marker;
  }
  const settle = (p) =>
    p.then((v) => v, (e) => String((e && e.message) || e));
  const e1 = await settle(g.spawn(workerMissing));
  const e2 = await settle(g.spawn(workerSyntax));
  const ok = await settle(g.spawn(workerOk));
  return { e1, e2, ok };
}

async function caseT11() {
  function worker() {
    return require('./inbody_util.mjs');
  }
  // Node >=22.12 require(esm) resolves a synchronous ESM graph; the
  // namespace crosses the unchanged RPC path as a described value.
  return g.spawn(worker);
}

async function caseT12() {
  function worker() {
    return require('./inbody_data.json');
  }
  return g.spawn(worker);
}

(async () => {
  const mode = process.argv[2] || 't3';
  try {
    let out;
    switch (mode) {
      case 't1': out = await caseT1(process.argv[3]); break;
      case 't3': out = await caseT3(); break;
      case 't4': out = await caseT4(); break;
      case 't5': out = await caseT5(); break;
      case 't6': out = await caseT6(); break;
      case 't7': out = await caseT7(); break;
      case 't8': out = await caseT8(); break;
      case 't9': out = await caseT9(); break;
      case 't10': out = await caseT10(); break;
      case 't11': out = await caseT11(); break;
      case 't12': out = await caseT12(); break;
      default:
        throw new Error('unknown mode: ' + mode);
    }
    process.stdout.write(JSON.stringify({ ok: true, out }) + '\n');
  } catch (e) {
    process.stdout.write(
      JSON.stringify({ ok: false, err: String((e && e.message) || e) }) + '\n');
  }
})();
