const net = require('net');
const fs = require('fs');
const Logger = require('./logger');
const packets = require('./packets');

const status = {};
const statusRequests = {};

const formatTime = (start, end) => {
  const gap = start.getTime() - end.getTime();
  if(gap < 2000) {
    return '\x1b[42m<2s\x1b[m';
  }
  return '\x1b[41m'+(gap/1000).toFixed()+'\x1b[m';
}

const timeTexts = [];

const logger = new Logger(100);

const formatBinary = (bytes=0) => {
  let unit = -1;
  while(bytes >= 1000) {
    bytes /= 1024;
    unit++;
  }
  const unitTxts = 'KMGTPEZYRQ';
  const wholeDigitCount = Math.floor(bytes).toFixed(0).length;
  const decimalCount = (bytes+'').split('.')[1]?.length ?? 0;
  return bytes.toFixed(Math.min(3 - wholeDigitCount, decimalCount))+(unitTxts[unit] ?? '')+'B';
}

const formatPastTime = (time, now) => {
  let gap = now - time;
  let unit = 'ms';
  const units = [[1000, 's'], [60, 'm'], [60, 'h'], [24, 'd'], [7, 'w']];
  for(const [factor, txt] of units) {
    if(gap/factor < 1)
      break;
    unit = txt;
    gap /= factor;
  }
  return gap.toFixed()+unit+' ago';
}

class SocketStatusLog {
  static statusColors = {paused: 41, overflow: 41, on: 42, ended: 100};
  static statusFgColors = {paused: 30, overflow: 30, on: 30, ended: 37};
  constructor(name) {
    this.time = Logger.Text('', {fgColor: 90})
    this.time.time = Date.now();
    timeTexts.push(this.time);
    this.readStatus = Logger.Text('', {width: 10, textAlign: 'center'});
    this.writeStatus = Logger.Text('', {width: 10, textAlign: 'center'});
    this.bytesReceived = Logger.Text('', {width: 8, textAlign: 'right'});
    this.bytesSent = Logger.Text('', {width: 8, textAlign: 'left'});
    this.readableLength = Logger.Text('', {width: 6, textAlign: 'right'});
    this.writableLength = Logger.Text('', {width: 6, textAlign: 'left'});
    this.name = name;
    status[name] = this;
  }
  attach(logger) {
    logger.spliceFooter(0, 0, Logger.Line().push(
      Logger.Text(this.name, {width: 20}),
      Logger.Text(' '),
      this.readStatus,
      Logger.Text(' '),
      this.bytesReceived,
      Logger.Text(' '),
      this.readableLength,
      Logger.Text(' ==> '),
      this.writableLength,
      Logger.Text(' '),
      this.bytesSent,
      Logger.Text(' '),
      this.writeStatus,
      Logger.Text(' '),
      this.time,
    ));
  }
  update(data) {
    this.time.time = Date.now();
    this.readStatus.updateText(data.readStatus);
    this.readStatus.setBgColor(SocketStatusLog.statusColors[data.readStatus]);
    this.readStatus.setFgColor(SocketStatusLog.statusFgColors[data.readStatus]);
    this.writeStatus.updateText(data.writeStatus);
    this.writeStatus.setBgColor(SocketStatusLog.statusColors[data.writeStatus]);
    this.writeStatus.setFgColor(SocketStatusLog.statusFgColors[data.writeStatus]);
    this.bytesSent.updateText('('+formatBinary(data.bytesSent)+')');
    this.bytesReceived.updateText('('+formatBinary(data.bytesReceived)+')');
    this.writableLength.updateText(formatBinary(data.writableLength));
    this.readableLength.updateText(formatBinary(data.readableLength));
  }
}

class TunnelRequest {
  /*
   *
   * ##########   1.03KB 0.98KB ########## 1.12KB         9.01KB 2.01KB ########## 1.19KB 2.31KB   ##########
   * # Local  #   <------------ # Tunnel # <------------  <------------ # Tunnel # <------------   #  HTTP  #
   * # Server #   ------------> #  Node  # ------------>  ------------> # Router # ------------>   # Client #
   * ##########          1.01KB ########## 9.12KB 8.81KB         22.1KB ########## 12.1KB 12.1KB   ##########
   *
   */
  constructor(id) {
    this.id = id;
    this.tunnelRouter = {};
    this.tunnelRouter.recvRead = Logger.Text('', {width: 6});
    this.tunnelRouter.recvNotRead = Logger.Text('', {width: 6});
    this.tunnelRouter.recvNotSent = Logger.Text('', {width: 6});
    this.tunnelRouter.recvSent = Logger.Text('', {width: 6});
    this.tunnelRouter.sendRead = Logger.Text('', {width: 6});
    this.tunnelRouter.sendNotRead = Logger.Text('', {width: 6});
    this.tunnelRouter.sendNotSent = Logger.Text('', {width: 6});
    this.tunnelRouter.sendSent = Logger.Text('', {width: 6});
    this.tunnelNode = {};
    this.tunnelNode.recvRead = Logger.Text('', {width: 6});
    this.tunnelNode.recvNotRead = Logger.Text('', {width: 6});
    this.tunnelNode.recvNotSent = Logger.Text('', {width: 6});
    this.tunnelNode.recvSent = Logger.Text('', {width: 6});
    this.tunnelNode.sendRead = Logger.Text('', {width: 6});
    this.tunnelNode.sendNotRead = Logger.Text('', {width: 6});
    this.tunnelNode.sendNotSent = Logger.Text('', {width: 6});
    this.tunnelNode.sendSent = Logger.Text('', {width: 6});
    statusRequests[id] = this;
  }
  attach(logger) {
    logger.spliceFooter(0, 0, Logger.Line().push(
      Logger.Text('', {width: 10, bgColor: 47}), Logger.Text('   '),
      this.tunnelNode.sendSent, Logger.Text(' '), this.tunnelNode.sendNotSent, Logger.Text(' '),
      Logger.Text('', {width: 10, bgColor: 47}), Logger.Text(' '), this.tunnelRouter.recvNotRead, Logger.Text(' '), this.tunnelRouter.recvRead,
      Logger.Text('   '), Logger.Text('', {width: 10, bgColor: 47})
    ), Logger.Line().push(
      Logger.Text(' ', {bgColor: 47}), Logger.Text('Local', {width: 8, textAlign: 'center'}), Logger.Text(' ', {bgColor: 47}), Logger.Text('   '),
      Logger.Text('<------------'), Logger.Text(' '), Logger.Text(' ', {bgColor: 47}), Logger.Text('Tunnel', {textAlign: 'center', width: 8}), Logger.Text(' ', {bgColor: 47}), Logger.Text(' '), Logger.Text('<------------'), Logger.Text('   '),
      Logger.Text(' ', {bgColor: 47}), Logger.Text('HTTP', {width: 8, textAlign: 'center'}), Logger.Text(' ', {bgColor: 47})
    ), Logger.Line().push(
      Logger.Text(' ', {bgColor: 47}), Logger.Text('Server', {width: 8, textAlign: 'center'}), Logger.Text(' ', {bgColor: 47}), Logger.Text('   '),
      Logger.Text('------------>'), Logger.Text(' '), Logger.Text(' ', {bgColor: 47}), Logger.Text('Node', {textAlign: 'center', width: 8}), Logger.Text(' ', {bgColor: 47}), Logger.Text(' '), Logger.Text('------------>'), Logger.Text('   '),
      Logger.Text(' ', {bgColor: 47}), Logger.Text('Client', {width: 8, textAlign: 'center'}), Logger.Text(' ', {bgColor: 47}),
    ), Logger.Line().push(
      Logger.Text('', {width: 10, bgColor: 47}), Logger.Text('   '), this.tunnelNode.recvRead, Logger.Text(' '),
      this.tunnelNode.recvNotRead, Logger.Text(' '),
      Logger.Text('', {width: 10, bgColor: 47}), Logger.Text(' '), this.tunnelRouter.sendNotSent, Logger.Text(' '), this.tunnelRouter.sendSent,
      Logger.Text('   '), Logger.Text('', {width: 10, bgColor: 47}),
    ));
  }
  update({itemMetadata, ...data}) {
    if(itemMetadata.updateFrom==='tunnelServer') {
      this.tunnelRouter.sendSent.updateText(formatBinary(data.bytesSent));
      this.tunnelRouter.sendNotSent.updateText(formatBinary(data.writableLength));
      this.tunnelRouter.recvNotRead.updateText(formatBinary(data.readableLength));
      this.tunnelRouter.recvRead.updateText(formatBinary(data.bytesReceived));
    } else {
      this.tunnelNode.sendSent.updateText(formatBinary(data.bytesSent));
      this.tunnelNode.sendNotSent.updateText(formatBinary(data.writableLength));
      this.tunnelNode.recvNotRead.updateText(formatBinary(data.readableLength));
      this.tunnelNode.recvRead.updateText(formatBinary(data.bytesReceived));
    }
  }
}

const main = async() => {
  try {
    await fs.promises.rm('/tmp/tunnellog.sock');
  } catch (_e){
    logger.log(_e.name);
  }

  logger.spliceFooter(0, 0, Logger.Line().push(Logger.Text('WELCOME TO OOTY')));
  const server = net.createServer((socket) => {
    // const txt = Logger.Text('Socket Here');
    // logger.spliceFooter(0, 0, Logger.Line().push(txt));
    // socket.on('close', () => txt.updateText('Socket was here'))
    socket.pipe(new packets.IncomingParseStream()).on('data', (received) => {
      try {
        const data = JSON.parse(received.body.toString());
        // logger.log(data);
        switch(data.type) {
          case 'heartbeat':
            // status[data.from] = new Date();
            break;
          case 'log':
            logger.log('\x1b[35m['+data.name+' '+new Date().toISOString()+']\x1b[m '+data.log);
            break;
          case 'status':
            if(data.itemMetadata?.type==='tunnelRequest') {
              if(!statusRequests[data.itemMetadata.connectionId]) {
                new TunnelRequest(data.itemMetadata.connectionId).attach(logger);
              }
              statusRequests[data.itemMetadata.connectionId].update(data);
            } else {
              if(!status[data.name]) {
                new SocketStatusLog(data.name).attach(logger);
              }
              status[data.name].update(data);
            }
            break;
          case 'tunnelRequestStatus':
            if(!status[data.name]) {
              new SocketStatusLog(data.id).attach(logger);
            }
            statusRequests[data.id].update(data);
            break;
          default:
            logger.log('Got unknown msg: '+JSON.stringify(data));
        }
      } catch (error) {
        logger.log(received.code, received.connectionId, JSON.stringify(received.body.toString()), received.body.toString('hex'));
        logger.log(error.stack)
      }
    })
  })

  setInterval(() => {
    const now = Date.now()
    timeTexts.forEach(i => i.updateText(formatPastTime(i.time, now)))
  }, 200);

  server.listen({path: '/tmp/tunnellog.sock'}, () => {
    logger.log('listening on sock file');
  });
}

main()
