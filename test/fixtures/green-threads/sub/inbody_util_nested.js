'use strict';
// Sub-dir nested dep: marker distinct from the fixtures-dir nested fixture,
// so the wrong resolution base (entry dir) yields 'nested-ok' and fails T6.
module.exports = { marker: 'nested-sub-ok' };
