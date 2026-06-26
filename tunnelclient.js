const net = require('net');
const stream = require('stream');
const packets = require('./packets');
const registerSocketLogs = require('./socketAnalyzer');
const LogSender = require('./logSender');
const logger = process.env.SENDLOGS ? new LogSender(false, 'tunnelClientCommon') : console;

const connections = new Map([]);
let lastTunnelId = process.env.TUNNELID;


if(!process.env.AUTH_TOKEN) {
  console.log('Authentication Token not given (AUTH_TOKEN)');
  process.exit(1);
}


const tunnelClient = registerSocketLogs(net.createConnection({
  host: process.env.TUNNELSERVERHOST,
  port: process.env.TUNNELSERVERPORT
}, () => {
  tunnelClient.write(packets.compile({code: 'REGISTER', body: Buffer.from(JSON.stringify({clientId: lastTunnelId, authToken: process.env.AUTH_TOKEN}))}));
  const tunnelHandler = tunnelClient.pipe(new packets.IncomingParseStream());
  tunnelHandler.on('data', d => {
    try {
      switch(d.code) {
        case 'REGISTERED':
          lastTunnelId = d.body.toString();
          logger.log('registered '+lastTunnelId);
          break;
        case 'CONNECT': {
          const connection = registerSocketLogs(new net.createConnection(process.env.LOCALSERVERPORT), (Math.random()*10000).toFixed(), {connectionId: d.connectionId, type: 'tunnelRequest', updateFrom: 'tunnelClient'})
          connections.set(d.connectionId, connection);
          connection.on('data', data => {
            const status = tunnelClient.write(packets.compile({
              code: 'DATA',
              connectionId: d.connectionId,
              body: data
            }));
            if(!status) {
              for(const [connId, conn] of connections)
                conn.pause();
            }
          });
          connection.on('close', () => {
            tunnelClient.write(packets.compile({
              code: 'DISCONNECT',
              connectionId: d.connectionId,
            }));
            connections.delete(d.connectionId);
          })
          connection.on('drain', () => {
            connection.pauseSent = false;
            tunnelBackpressureClient.write(packets.compile({
              code: 'CONTINUE',
              connectionId: d.connectionId,
            }));
          })
          break;
        }
        case 'DATA': {
          const status = connections.get(d.connectionId).write(d.body);
          if(!status && !connections.get(d.connectionId).pauseSent) {
            connections.get(d.connectionId).pauseSent = true;
            tunnelBackpressureClient.write(packets.compile({
              code: 'PAUSE',
              connectionId: d.connectionId,
            }))
          }
          break;
        }
        case 'DISCONNECT':
          connections.get(d.connectionId)?.destroy();
          break;
        case 'PAUSE':
          connections.get(d.connectionId).pause();
          connections.get(d.connectionId).pauseReceived = true;
          break;
        case 'CONTINUE':
          if(!tunnelClient.writableNeedDrain)
            connections.get(d.connectionId).resume();
          connections.get(d.connectionId).pauseReceived = false;
          break;
        default:
          logger.log('Unknown Code '+JSON.stringify(d));
      }
    } catch (error) {
      logger.log(error.stack);
    }
  })
  tunnelClient.on('drain', () => {
    for(const [connId, conn] of connections) {
      if(!conn.pauseReceived)
        conn.resume();
    }
  })
  tunnelHandler.on('close', () => {
    connections.forEach(i => {
      i.end();
    })
  })
  




  const tunnelBackpressureClient = registerSocketLogs(net.createConnection({
    host: process.env.TUNNELSERVERHOST,
    port: process.env.TUNNELSERVERPORT
  }, () => {
    tunnelBackpressureClient.write(packets.compile({code: 'REGISTER', body: Buffer.from(JSON.stringify({clientId: lastTunnelId, authToken: process.env.AUTH_TOKEN}))}));
    const tunnelHandler = tunnelBackpressureClient.pipe(new packets.IncomingParseStream());
    tunnelHandler.on('data', d => {
      try {
        const conn = d.connectionId && connections.get(d.connectionId);
        switch(d.code) {
          case 'PAUSE':
            if(conn) {
              connections.get(d.connectionId).pause();
              connections.get(d.connectionId).pauseReceived = true;
            }
            break;
          case 'CONTINUE':
            if(conn) {
              if(!tunnelClient.writableNeedDrain)
                conn.resume();
              conn.pauseReceived = false;
            }
            break;
          default:
            logger.log('Unknown BP Code '+JSON.stringify(d));
        }
      } catch (error) {
        logger.log(error.stack);
      }
    })
    tunnelHandler.on('close', () => {})
  }), 'tunnelBPClient');

}), 'tunnelClient', {type: 'tunnelClient'});


