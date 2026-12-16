'use strict';
// Cycle fixture A <-> B: B requires A while A is still mid-load, so B sees
// A's PARTIAL exports ({} -- module.exports not yet reassigned). Standard
// CJS cycle semantics; the feed registry must settle this without a hang or
// crash (T9).
const b = require('./inbody_cycle_b.js');
module.exports = {
  name: 'a',
  bName: b.name,
  bSawPartialA: b.sawPartialA === true,
};
