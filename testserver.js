const http = require('http');
const Logger = require('./logger');

const lines = [];
const logger = new Logger(() => lines, 100);

const server = http.createServer((req, res) => {
  req.pause();
  setInterval(() => {
    req.resume();
    setTimeout(() => {
      req.pause();
    }, 200);
  }, 4000);
  let size = 0;
  req.on('data', (d) => {
    size += d.length;
    lines[0] = size;
  })
  req.on('end', () => {
    res.writeHead(200, {'Content-Type': 'text/plain'});
    res.end('thank you');
  })
})

server.listen(8000, () => {
  console.log('server listening on port 8989');
})
