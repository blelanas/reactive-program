// mock-server.js
// Same server as in the lab, plus two optional failure switches for Task 5:
//   FAIL_500=<n>  -> page /<n> answers HTTP 500
//   HANG=<n>      -> page /<n> never answers
// Example (PowerShell):  $env:FAIL_500=3; $env:HANG=5; node mock-server.js
// Example (bash):        FAIL_500=3 HANG=5 node mock-server.js
import http from 'node:http';

const pages = Number(process.env.PAGES ?? 200);
const fail500 = process.env.FAIL_500 !== undefined ? Number(process.env.FAIL_500) : null;
const hang = process.env.HANG !== undefined ? Number(process.env.HANG) : null;

http.createServer((req, res) => {
  const n = Number(new URL(req.url, 'http://x').pathname.slice(1)) || 0;

  if (n === hang) return; // never respond (simulates a dead upstream)

  const links = [n * 2 + 1, n * 2 + 2].filter(x => x < pages)
    .map(x => `<a href="/${x}">p${x}</a>`).join(' ');

  setTimeout(() => {                           // simulate 100–300 ms latency
    if (n === fail500) {
      res.writeHead(500, { 'Content-Type': 'text/plain' });
      return res.end('Internal Server Error');
    }
    res.writeHead(200, { 'Content-Type': 'text/html' });
    res.end(`<html><body>Page ${n} ${links}</body></html>`);
  }, 100 + Math.random() * 200);

}).listen(4000, () => console.log(
  `mock on :4000 (pages=${pages}, fail500=${fail500 ?? '-'}, hang=${hang ?? '-'})`
));
