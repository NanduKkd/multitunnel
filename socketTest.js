const net = require('net');
const registerSocketLogs = require('./socketAnalyzer');
const Logger = require('./logger');

const lines = [];
const logger = new Logger(() => lines, 100);

const wait = (ms) => new Promise(res => setTimeout(res, ms));

const onConnectionReady = async(_sock) => {
  const sock = registerSocketLogs(_sock, 'client');
  sock.on('statusLog', line => {
    lines[1] = 'connection '+line;
  })
  sock.on('log', (...args) => {
    logger.log('connection got', ...args);
  })
  sock.on('data', (d) => {
    logger.log('connection got data', d.toString());
  })
  /*
  sock.pause();
  await wait(1000);
  sock.write('send');
  await wait(1000);
  sock.write('send');
  await wait(1000);
  sock.write('send');
  await wait(1000);
  sock.write('send');
  sock.resume();
  */
  sock.write('pause');
  await wait(1000);
  sock.write('some data in here that you may not mind');
  await wait(1000);
  sock.write('some data in here that you may not mind');
  await wait(1000);
  sock.write('some data in here that you may not mind');
  await wait(1000);
  sock.write('some data in here that you may not mind');
}

const main = async() => {
  const server = net.createServer({highWaterMark: 10}, (_client) => {
    logger.log(_client.readableHighWaterMark);
    const client = registerSocketLogs(_client, 'server');
    client.on('data', (d) => {
      if(d.toString()==='pause') {
        client.pause();
        setTimeout(() => client.resume(), 6000);
      }
      else if(d.toString()==='send')
        client.write('some data being sent');
      logger.log('server got data', d.toString());
    })
    client.on('statusLog', line => {
      lines[0] = 'server '+line;
    })
    client.on('log', (...args) => {
      logger.log('server got', ...args);
    })
  })
  server.listen(3000, () => {
    const sock = net.connect(3000, {}, () => {
      onConnectionReady(sock);
    })
  })
}


main();
