const http = require('http');
const fs = require('fs');
const { Blob } = require('buffer');
const Logger = require('./logger');

/*
const lines = new Array(10).fill(0);
const logger = new Logger(() => lines);

const doit = (ind) => {
  const req = http.request('http://localhost:9800/[CC] 100 Days of Love 2015 Malayalam 720p HDRip x264.mkv', res => {
    res.pause();
    setInterval(() => {
      setTimeout(() => {
        res.pause();
      }, 10)
      res.resume();
    }, 3000);
    res.on('data', d => {
      lines[ind] += d.length;
    })
    res.on('end', () => {
      process.exit();
    })
  })
  req.end();
}

lines.forEach((_,ind) => doit(ind), 50);
*/

const doIt = async() => {
  const logger = new Logger(() => [
    'status: '+req.writableLength+' '+req.bytesWritten,
  ], 100)

  const boundary = '----NandaKrishnanKakkad7HspUosGHHHkQZXy';
  const filename = 'premalu.mkv';
  const fromFile = '/Users/nandakrishnan/Downloads/[MS] Premalu (2024) Malayalam HDRip 720p HEVC 2.mkv';

  const req = http.request('http://localhost:9800/', {
    headers: {'Content-Type': 'multipart/form-data; boundary='+boundary},
    method: 'POST',
  }, res => {
    logger.log(''+res.statusCode);
    res.setEncoding('utf8');
    res.on('error', console.error)
    if(res.statusCode >= 400)
      res.on('data', console.log);
    res.on('end', () => {
      logger.log('end')
      process.exit();
    });
  })
  req.bytesWritten = 0;
  req._write = req.write;
  req.write = (d) => {
    req._write(d);
    req.bytesWritten += d.length;
  }
  req.write('--'+boundary+'\r\nContent-Disposition: form-data; name="file"; filename="'+filename+'"\r\nContent-Type: application/octet-stream\r\n\r\n');
  const rs = fs.createReadStream(fromFile);
  rs.on('data', data => {
    req.write(data);
  })
  rs.on('end', () => {
    req.write('\r\n--'+boundary+'--');
    req.end();
  })
}

doIt();
