// gt_partial_stream_client.js
// Client for gt_partial_stream_example.js: requests the page and prints how many
// chunks arrived (one per body.write()), plus the reassembled string.
const http = require('http');

http.get(`http://localhost:8080/`, (res) => {
  const chunks = [];
  res.on('data', (d) => chunks.push(String(d)));
  res.on('end', () => {
    console.log('server sent', chunks.length, 'chunks:');
    console.log('  ->', JSON.stringify(chunks)); // watch it split into halves
    console.log('  reassembled:', JSON.stringify(chunks.join('')));
  });
}).on('error', (e) => {
  console.error(e);
  process.exit(1);
});
