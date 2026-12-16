'use strict';
// gt_hn_stream_server_utils.js -- pure-JS HTML helpers for the streaming HN
// example, required IN-BODY by its story workers (green require feed bridge).
// Keep dependency-free so it feeds cleanly.

function decodeEntities(s) {
  return s.replace(/&(#x?[0-9a-fA-F]+|[a-zA-Z]+);/g, (m, ent) => {
    const named = { amp: '&', lt: '<', gt: '>', quot: '"', apos: "'", nbsp: ' ' }[ent];
    if (named !== undefined) return named;
    const hex = ent[1] === 'x' || ent[1] === 'X';
    const cp = parseInt(hex ? ent.slice(2) : ent.slice(1), hex ? 16 : 10);
    return cp > 0 && cp <= 0x10ffff ? String.fromCodePoint(cp) : m;
  });
}

function toRawText(html) {
  return decodeEntities(
    html
      .replace(/<script[\s\S]*?<\/script>/gi, ' ')
      .replace(/<style[\s\S]*?<\/style>/gi, ' ')
      .replace(/<!--[\s\S]*?-->/g, ' ')
      .replace(/<[^>]*>/g, ' '),
  ).replace(/\s+/g, ' ').trim();
}

function extractTitle(html) {
  const m = html.match(/<title[^>]*>([\s\S]*?)<\/title>/i);
  return m ? decodeEntities(m[1]).replace(/\s+/g, ' ').trim() : '';
}

module.exports = { decodeEntities, toRawText, extractTitle };
