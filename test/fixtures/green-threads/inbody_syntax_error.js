// Deliberately broken on purpose: feeding it must fail cleanly with a
// SyntaxError-shaped rejection (T10) -- "green require RPC:
// require('inbody_syntax_error.js') threw: <msg>", never a crash, and the
// process must survive (a later require still works). This is the ONE
// fixture that fails `node --check` by design.
module.exports = ;
