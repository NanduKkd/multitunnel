const { spawn } = require('node:child_process');
const http = require('node:http');

const wait = ms => new Promise(res => setTimeout(res, ms));

const logProcess = (proc, name, onData=()=>{}) => {
  proc.stdout.setEncoding('utf8');
  proc.stdout.on('data', d => {
    console.log('\x1b[90m'+new Date().toISOString().split('T')[1]+'\x1b[39m \x1b[36m'+name+' \x1b[30;47mLOG\x1b[39;49m '+d.trim());
    onData(d, 'log');
  })
  proc.stderr.setEncoding('utf8');
  proc.stderr.on('data', d => {
    console.log('\x1b[90m'+new Date().toISOString().split('T')[1]+'\x1b[39m \x1b[36m'+name+' \x1b[30;101mERR\x1b[39;49m '+d.trim());
    onData(d, 'error');
  })
}

const main = async() => {
  let router, node, server;
  try {
    console.log('tunnel router starting');
    router = spawn('node', ['tunnelserver.js'], { env: {...process.env, PUBLICPORT: '6060', TUNNELPORT: '5050', AUTH_TOKEN: 'abc'} })
    logProcess(router, 'tunnrout', txt => {
      if(txt.includes('ETIMEDOUT'))
        console.log('\x1b[91mYAAY GOT TIMEOUT!!!!\x1b[39m', txt);
      else
        console.log('Still waiting...');
    });
    await wait(1000);
    console.log('tunnel node starting');
    node = spawn('node', ['tunnelclient.js'], { env: {...process.env, TUNNELSERVERPORT: '5050', TUNNELSERVERHOST: 'localhost', TUNNELID: 'localhost:6060', LOCALSERVERPORT: '3000', AUTH_TOKEN: 'abc'} });
    logProcess(node, 'tunnnode');
    console.log('local server starting');
    server = http.createServer((req, res) => {
      res.end('hey there');
    })
    await new Promise(resolve => server.listen(3000, resolve))
    console.log('local server ready, sending request in 1s');
    await wait(3600000);
    console.log('sending request');
    const responseTxt = await new Promise((resolve, reject) => {
      const req = http.request('http://localhost:6060/abc', res => {
        let txt = '';
        res.setEncoding('utf8');
        res.on('data', chunk => {
          txt += chunk;
        })
        res.on('error', e => {
          const error = new Error('Response failed');
          error.cause = e;
          reject(error);
        })
        res.on('end', () => {
          resolve(txt);
        })
      });
      req.on('error', e => {
        const error = new Error('Request failed');
        error.cause = e;
        reject(error);
      })
      req.end();
    })
    if(responseTxt==='hey there') console.log('YAAY WORKED!', responseTxt);
    else console.log('sorry, got wrong response', JSON.stringify(responseTxt));
  } catch (error) {
    console.error(error);
  } finally {
    node?.kill();
    router?.kill();
    server?.close();
  }
}

main();
