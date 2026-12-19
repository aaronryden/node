'use strict';
// Tier-1 in-body require fixture: a pure-JS utility fed to green bodies.
// threadWho() reads the in-body `g` shell (installed in every async body
// ctx), so T8 can prove the module ran on the worker's own thread. The
// node:os require + the nested relative require exercise the two crossing
// rules (T5 RPC fallback, T6 injected-require base) on every feed.
const os = require('node:os');
const nested = require('./inbody_util_nested.js');

function toRawText(html) {
  return String(html).replace(/<[^>]*>/g, '');
}

function threadWho() {
  return g.threadId();
}

module.exports = {
  marker: 'inbody-util-ok',
  toRawText,
  threadWho,
  platform: os.platform(),
  nestedMarker: nested.marker,
};
