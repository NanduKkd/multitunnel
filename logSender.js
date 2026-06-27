const net = require('net');
const packets = require('./packets');

const processName = process.env.SENDLOGS;

class LogSender {
  constructor(heartbeat, name, itemMetadata) {
    this.name = name;
    this.itemMetadata = itemMetadata;
    try {
      this.connection = net.connect({path: '/tmp/tunnellog.sock'}, () => {
        if(heartbeat) {
          this.heartbeat = setInterval(() => {
            this.send({type: 'heartbeat', from: name});
          }, 1000);
        }
      })
    } catch (error) {
      console.error(error);
    }
  }
  log(log) {
    this.send({type: 'log', log, name: this.name})
  }
  status(readStatus, writeStatus, bytesSent, writableLength, bytesReceived, readableLength) {
    this.send({
      type: 'status',
      itemMetadata: this.itemMetadata,
      readStatus,
      writeStatus,
      bytesSent,
      writableLength,
      bytesReceived,
      readableLength,
      processName,
      name: this.name,
    })
  }
  tunnelRequestStatus(id, updateFrom, data){
    this.send({
      type: 'tunnelRequestStatus',
      id, updateFrom,
      ...data
    });
  }
  send(msg) {
    this.connection.write(packets.compile({
      code: 'DATA',
      body: Buffer.from(JSON.stringify(msg)),
    }));
    /*
    const stream = require('fs').createWriteStream('./abc.log');
    stream.write(this.connection.writableLength);
    stream.destroy();
    */
  }
  stop() {
    if(this.heartbeat) clearInterval(this.heartbeat);
  }
}
function ifTTY(str, otherStr='') {
  if(process.stdout.isTTY) return str;
  return otherStr;
}

class NormalLogger {
  constructor(name, metadata) {
    this.name = name;
    this.itemMetadata = metadata;
  }
  stop(){}
  status (...args) { this.print(ifTTY('\x1b[37;45m', '[')+'status'+ifTTY('\x1b[39;49m', ']'), ...args); }
  log(...args) { this.print(ifTTY('\x1b[30;47m', '[')+'log'+ifTTY('\x1b[39;49m', ']'), ...args); }
  logPrefix() {
    return ''
      + ifTTY('\x1b[90m') + new Date().toISOString().split('T')[1] + ifTTY('\x1b[39;49m') + ' '
      + ifTTY('\x1b[36m') + '[' + this.name + ']' + ifTTY('\x1b[39;49m')
      + ( this.itemMetadata ?
        ' ' + ifTTY('\x1b[33m') + JSON.stringify(this.itemMetadata) + ifTTY('\x1b[39;49m')
      : '')
  }
  print(...args) { console.log(this.logPrefix(), ...args); }
}

module.exports = (heartbeat, name, itemMetadata) => {
  if(process.env.SENDLOGS)
    return new LogSender(heartbeat, name, itemMetadata)
  else {
    return new NormalLogger(name, itemMetadata);
  }
}
