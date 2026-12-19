// ESM fixture: the feed branch excludes .mjs (/.c?js$/ only), so require()
// keeps the emb-RPC path -- and Node >=22.12 require(esm) resolves this
// synchronous graph (T11 asserts the namespace crosses the wire).
export const marker = 'inbody-esm-ok';
