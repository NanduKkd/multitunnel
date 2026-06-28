const net = require('net');
const packets = require('./packets');
const logger = require('./logSender')(false, 'tunnelServerCommon');
const registerSocketLogs = require('./socketAnalyzer');

if(!process.env.AUTH_TOKEN) {
  logger.log('Authentication Token not given (AUTH_TOKEN)');
  process.exit(1);
}

const random = (letters) => {
  let out = '';
  const chars = 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789';
  for(let i=0; i<letters; i++) {
    out += chars[Math.floor(Math.random() * chars.length)];
  }
  return out;
}

const tunnelClients = new Map([]);
const tunnelBackpressureClients = new Map();

const tunnelServer = net.createServer({keepAlive: true}, (socket) => {
  socket.setKeepAlive(true, 0, 5000);
  socket = registerSocketLogs(socket, 'tunnelServer', {type: 'tunnelServer'});
  const socketHandler = socket.pipe(new packets.IncomingParseStream());
  let isBackpressureClient = false;
  let clientId;
  setTimeout(() => {
    if(!clientId) {
      logger.log('Socket Not Registered in 5 seconds, Force Closing');
      socket.destroy();
    }
  }, 5000);
  socket.on('error', e => {
    logger.log(e.stack, 'ERRORR FROM TUNNEL CLIENT', clientId)
  })
  socketHandler.on('data', (d) => {
    try {
      if(d.code!=='REGISTER' && !clientId) {
        throw new Error('Non-Register Code before Register - '+JSON.stringify(d).substring(0, 30)+'...');
      }
      switch(d.code) {
        case 'REGISTER': {
          const json = JSON.parse(d.body.toString());
          if(json.authToken !== process.env.AUTH_TOKEN) {
            socket.destroy();
            throw new Error('Authentication Token does not match for client clientId='+json.clientId+' token='+json.authToken);
          }
          clientId = json.clientId || random(20);
          if(tunnelClients.has(clientId)) {
            if(tunnelBackpressureClients.has(clientId)) {
              socket.destroy();
              throw new Error(clientId+' tunnel client already exists');
            }
            isBackpressureClient = true;
            tunnelBackpressureClients.set(clientId, socket);
            return;
          }
          socket.write(packets.compile({code: 'REGISTERED', body: Buffer.from(clientId)}));
          tunnelClients.set(clientId, socket)
          socket.conns = new Map([]);
          break;
        }
        case 'PAUSE':
          tunnelClients.get(clientId).conns.get(d.connectionId).pause();
          tunnelClients.get(clientId).conns.get(d.connectionId).pauseReceived = true;
          break;
        case 'CONTINUE':
          tunnelClients.get(clientId).conns.get(d.connectionId).pauseReceived = false;
          if(!tunnelClients.get(clientId).writableNeedDrain)
            tunnelClients.get(clientId).conns.get(d.connectionId).resume();
          break;
        case 'DISCONNECT':
          socket.conns.get(d.connectionId)?.destroy();
          break;
        case 'DATA': {
          const conn = socket.conns.get(d.connectionId);
          if(!conn) break;
          const status = conn.write(d.body);
          if(!status && !conn.pauseSent) {
            conn.pauseSent = true;
            const backPressureSocket = tunnelBackpressureClients.get(clientId);
            if(backPressureSocket)
              backPressureSocket.write(packets.compile({code: 'PAUSE', connectionId: d.connectionId}))
            else
              socket.write(packets.compile({code: 'PAUSE', connectionId: d.connectionId}))
          }
          break;
        }
        default:
          logger.log('Unknown Code '+JSON.stringify(d));
      }
    } catch (error) {
      logger.log(error.stack+' -----');
    }
  })
  socket.on('drain', () => {
    for(const [connId, conn] of socket.conns) {
      if(!conn.pauseReceived)
        conn.resume();
    }
  })
  socketHandler.on('close', () => {
    logger.log('TUNNEL CLIENT SOCKET CLOSED', clientId);
    if(isBackpressureClient)
      tunnelBackpressureClients.delete(clientId);
    else
      tunnelClients.delete(clientId);
  })
});

const getConnectionId = (tunnelId) => {
  for(let i=1; i<256; i++) {
    if(!tunnelClients.get(tunnelId).conns.get(i)) {
      return i;
    }
  }
  throw new Error('Connections full for this tunnel client');
}

const publicServer = net.createServer({keepAlive: true}, (socket) => {
  socket = registerSocketLogs(socket, (Math.random()*10000).toFixed(), (Math.random()*10000).toFixed())
  let connectionId = null, tunnelClientId = null;
  let buff = Buffer.from([]);
  socket.on('error', e => {
    if(e.code==='EPIPE' || e.code==='ECONNRESET') {
      if(connectionId) {
        tunnelClients.get(tunnelClientId).write(packets.compile({code: 'DISCONNECT', connectionId}));
        tunnelClients.get(tunnelClientId).conns.delete(connectionId);
        return;
      }
    }
    logger.log(e.stack+' +++++ '+connectionId)
  });
  socket.on('data', (d) => {
    try {
      if(!connectionId) {
        const str = d.toString();
        buff = Buffer.concat([buff, d]);
        const match = /Host: (?<hostHeader>.+)/.exec(str);
        if(match) {
          tunnelClientId = match.groups.hostHeader.split('.')[0];
          if(tunnelClientId && tunnelClients.has(tunnelClientId)) {
            connectionId = getConnectionId(tunnelClientId);
            socket.setItemMetadata({connectionId, type: 'tunnelRequest', updateFrom: 'tunnelServer'})
            tunnelClients.get(tunnelClientId).conns.set(connectionId, socket);
            tunnelClients.get(tunnelClientId).write(packets.compile({code: 'CONNECT', connectionId}));
            tunnelClients.get(tunnelClientId).write(packets.compile({code: 'DATA', connectionId, body: buff}));
            buff = null;
            return;
          } else {
            const msg = 'You are trying to access an unknown tunnel node';
            socket.end(`HTTP/1.1 503 Service Unavailable
Server: multitunnel.nandakrishnan.in
Date: ${new Date().toISOString()}
Content-Type: text/plain
Content-Length: ${msg.length}
Connection: keep-alive

${msg}`);
            socket.end();
            return;
          }
        }
      } else {
        const status = tunnelClients.get(tunnelClientId).write(packets.compile({code: 'DATA', connectionId, body: d}));
        if(!status) {
          for(const [connId, sock] of tunnelClients.get(tunnelClientId).conns) {
            sock.pause();
          }
        }
      }
    } catch (error) {
      logger.log(error.stack);
    }
  })
  socket.on('drain', () => {
    if(connectionId) {
      const backPressureSocket = tunnelBackpressureClients.get(tunnelClientId);
      if(backPressureSocket)
        backPressureSocket.write(packets.compile({code: 'CONTINUE', connectionId}))
      else
        tunnelClients.get(tunnelClientId).write(packets.compile({code: 'CONTINUE', connectionId}));
      socket.pauseSent = false;
    }
  })
  socket.on('close', () => {
    if(connectionId) {
      tunnelClients.get(tunnelClientId).write(packets.compile({code: 'DISCONNECT', connectionId}));
      tunnelClients.get(tunnelClientId).conns.delete(connectionId);
    }
  })
})

tunnelServer.listen(process.env.TUNNELPORT, () => {
  logger.log('Tunnel server running on port '+process.env.TUNNELPORT);
})
publicServer.listen(process.env.PUBLICPORT, () => {
  logger.log('Public server running on port '+process.env.PUBLICPORT);
})
