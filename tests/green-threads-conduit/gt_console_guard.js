'use strict';
// Gate (CEO §5 item 9b): the green-realm console is no longer a silent stub.
// V8 installs a console object on every context global, but its builtins are
// no-op drops without an isolate console delegate -- so a body's console.log
// used to vanish with no trace (the documented data-loss danger). The green
// realm now carries a console guard Proxy whose get trap throws a descriptive
// named Error on ANY property access, pointing at the supported output
// channels. `typeof console` must stay 'object' (plain-object target) and
// console-free bodies must be unaffected.
const g = require('green_threads');

let failures = 0;
function check(ok, msg) {
  console.log((ok ? '  ok  - ' : '  FAIL- ') + msg);
  if (!ok) failures++;
}

setTimeout(() => {
  console.log('GT_CONSOLE_GUARD_WEDGE watchdog 15s');
  process.exit(3);
}, 15000);

async function consoleThrowMsg(body) {
  try {
    await g.spawn(body);
    return null; // resolved -- guard failed to throw
  } catch (e) {
    return String((e && e.message) || e);
  }
}

(async () => {
  // T1: console.log throws descriptively (names the property + channels).
  const msg = await consoleThrowMsg(function logBody() {
    console.log('x');
    return 1;
  });
  if (msg === null) {
    check(false, 'T1 console.log rejected (body resolved silently)');
  } else {
    check(/console\.log/.test(msg), 'T1 names console.log');
    check(/unavailable/.test(msg), 'T1 says unavailable');
    check(/postMessage|conduit/.test(msg), 'T1 points at supported channels');
  }

  // T2: console.error and console.warn guarded the same way.
  const emsg = await consoleThrowMsg(function errorBody() {
    console.error('x');
    return 1;
  });
  check(emsg !== null && /console\.error/.test(emsg),
    'T2 console.error throws (' + JSON.stringify(emsg) + ')');
  const wmsg = await consoleThrowMsg(function warnBody() {
    console.warn('x');
    return 1;
  });
  check(wmsg !== null && /console\.warn/.test(wmsg),
    'T2 console.warn throws (' + JSON.stringify(wmsg) + ')');

  // T3: typeof console stays 'object' (guard target is a plain object).
  try {
    const r = await g.spawn(function shapeBody() {
      return { t: typeof console };
    });
    check(r && r.t === 'object', 'T3 typeof console object on green');
  } catch (e) {
    check(false, 'T3 shape probe ran (threw ' + String(e) + ')');
  }

  // T4: console-free body unaffected by the guard.
  try {
    const r = await g.spawn(function plainBody() {
      return 42;
    });
    check(r === 42, 'T4 console-free body returns 42');
  } catch (e) {
    check(false, 'T4 plain body ran (threw ' + String(e) + ')');
  }

  if (failures === 0) {
    console.log('GT_CONSOLE_GUARD_OK');
    process.exit(0);
  }
  console.log('GT_CONSOLE_GUARD_FAIL failures=' + failures);
  process.exit(1);
})();