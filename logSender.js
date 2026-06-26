const net = require('net');
const packets = require('./packets');

const processName = process.env.SENDLOGS;

module.exports = class LogSender {
  check() {
    if(!process.env.SENDLOGS)
      return false;
    return true;
  }
  constructor(heartbeat, name, itemMetadata) {
    this.name = name;
    this.itemMetadata = itemMetadata;
    if(!this.check()) return;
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
    if(!this.check()) return;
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
    if(!this.check()) return;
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
    if(!this.check()) return;
    if(this.heartbeat) clearInterval(this.heartbeat);
  }
}
