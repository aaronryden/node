'use strict';
// T6 discrimination fixture: lives in a SUBDIRECTORY next to its nested dep,
// so a successful './inbody_util_nested.js' resolve proves the injected
// require anchors at the FED MODULE's dir (this dir) -- resolving against the
// entry dir would pick the differently-marked fixtures-dir sibling and fail.
const nested = require('./inbody_util_nested.js');
module.exports = { nestedMarker: nested.marker };
