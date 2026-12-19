'use strict';
// Gate (CEO §5 item 9a): a module-scope `const os = require('os')` referenced
// from a spawn body must NOT die on a bare "os is not defined" ReferenceError.
// The closure lift cannot structured-capture function-bearing values (Node
// module namespaces share embedding SFIs), so pass 2 now installs an honest
// named-rejection Proxy under the binding's name: the body's first touch
// throws a descriptive Error naming the binding and pointing at the proven
// inline-require RPC fix. Plain data must still lift exact, inline require
// must still work through the RPC bridge, and realm proofs must hold.
const g = require('green_threads');
const os = require('os'); // module-scope require'd binding (function-bearing)

const MAGIC = 42;
const CFG = { name: 'gate-cfg', nested: { n: 7 } };

let failures = 0;
function check(ok, msg) {
  console.log((ok ? '  ok  - ' : '  FAIL- ') + msg);
  if (!ok) failures++;
}

setTimeout(() => {
  console.log('GT_MODULE_SCOPE_REJECT_WEDGE watchdog 15s');
  process.exit(3);
}, 15000);

(async () => {
  // T1: module-scope binding -> honest named rejection (never bare undefined).
  try {
    const r = await g.spawn(function moduleScopeBody() {
      return os.platform();
    });
    check(false, 'T1 module-scope os rejected (resolved with ' +
      JSON.stringify(r) + ')');
  } catch (e) {
    const msg = String((e && e.message) || e);
    check(/module-scope binding/.test(msg), 'T1 names the binding class');
    check(/require\('os'\)/.test(msg), 'T1 points at inline require');
    check(!/^os is not defined/.test(msg), 'T1 not a bare ReferenceError');
    check(msg.length > 0, 'T1 rejection carries a message');
  }

  // T2: plain captured data still lifts exact alongside the reject install.
  try {
    const r = await g.spawn(function dataBody() {
      return { magic: MAGIC, name: CFG.name, n: CFG.nested.n };
    });
    check(r && r.magic === MAGIC && r.name === 'gate-cfg' && r.n === 7,
      'T2 plain data lifts exact (' + JSON.stringify(r) + ')');
  } catch (e) {
    check(false, 'T2 plain data lifted (threw ' + String(e) + ')');
  }

  // T3: inline require inside the body works via the RPC bridge.
  try {
    const r = await g.spawn(function inlineBody() {
      const osInline = require('os');
      return osInline.platform();
    });
    check(r === os.platform(), 'T3 inline require RPC (' +
      JSON.stringify(r) + ' vs ' + JSON.stringify(os.platform()) + ')');
  } catch (e) {
    check(false, 'T3 inline require worked (threw ' + String(e) + ')');
  }

  // T4: realm proof -- green globals stay isolated.
  try {
    const r = await g.spawn(function realmBody() {
      return { proc: typeof process };
    });
    check(r && r.proc === 'undefined', 'T4 typeof process undefined on green');
  } catch (e) {
    check(false, 'T4 realm probe ran (threw ' + String(e) + ')');
  }

  if (failures === 0) {
    console.log('GT_MODULE_SCOPE_REJECT_OK');
    process.exit(0);
  }
  console.log('GT_MODULE_SCOPE_REJECT_FAIL failures=' + failures);
  process.exit(1);
})();