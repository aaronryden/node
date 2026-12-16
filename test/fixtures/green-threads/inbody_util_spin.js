'use strict';
// Busy-wait fixture (~300 ms) for the T8 timing-parallelism fallback.
function spin() {
  const end = Date.now() + 300;
  while (Date.now() < end) {
    // busy
  }
  return 'spun';
}

module.exports = { spin };
