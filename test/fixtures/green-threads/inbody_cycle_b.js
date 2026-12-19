'use strict';
// Cycle fixture B: requires A while A is mid-load -- must settle with A's
// partial exports, never hang or crash (T9).
const a = require('./inbody_cycle_a.js');
const sawPartialA =
  a !== null && typeof a === 'object' && a.name === undefined;
module.exports = { name: 'b', sawPartialA };
