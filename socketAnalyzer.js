const events = require('events');
const registerLogSender = require('./logSender');

class SocketAnalyzer extends events.EventEmitter {
  readBuffer = Buffer.from([]);
  bytesRead = 0;
  constructor(socket, name, itemMetadata) {
    super();
    this.socket = socket;
    this.logSender = registerLogSender(false, name, itemMetadata);
    this.on('newListener', (event) => {
      if(!this.listenerCount(event)) {
        switch(event) {
          case 'data':
            setImmediate(() => this._gotReadClient());
            break;
          case 'readable':
          case 'resume':
          case 'pause':
          case 'log':
            break;
          default:
            this.socket.on(event, (...args) => this.emit(event, ...args));
        }
      }
    })
  }
  setItemMetadata(a) {
    this.logSender.itemMetadata = a;
  }
  _emitLog() {
    this.logSender.status(
      this.isPaused() ? 'paused' : this.readable ? 'on' : 'ended',
      this.socket.writableNeedDrain ? 'overflow' : this.socket.writable? 'on' : 'ended',
      this.socket.bytesWritten,
      this.socket.writableLength,
      this.bytesRead,
      this.readableLength,
    );
    this.emit('log', 'sent status');
  }
  _log(...args) {
    this.emit('log', ...args);
  }
  get readableLength() {
    return this.readBuffer.length;
  }
  get readable() {
    return this.socket.readable;
  }
  _read(data) {
    let read = false;
    data = Buffer.concat([this.readBuffer, data]);
    if(!this._paused) {
      if(this.listenerCount('data')) {
        this.emit('data', data)
        read = true;
      }
      if(this._pipeTarget && !this._pipeTarget.writableNeedDrain) {
        this._pipeTarget.write(data);
        read = true;
      }
    }
    if(read) {
      this._log('read length calc', this.bytesRead, data.length);
      this.bytesRead += data.length;
      this.readBuffer = Buffer.from([]);
    }
    return read;
  }
  _sendReadable(data) {
    if(!this._read(data)) {
      this.readBuffer = Buffer.concat([this.readBuffer, data]);
    }
    this._emitLog();
  }
  pipe(writable) {
    this._pipeTarget = writable;
    this._gotReadClient();
    return writable;
  }
  isPaused() {
    return this._paused;
  }
  pause() {
    this._paused = true;
    this.emit('pause');
  }
  resume() {
    this._paused = false;
    if(this._read(Buffer.allocUnsafe(0)))
      this.readBuffer = Buffer.from([]);
    this._emitLog();
    this.emit('resume');
    this._continueRead();
  }
  write(data) {
    const success = this.socket.write(data);
    if(this.socket.writableLength) {
      this._writableNeedCheck();
    }
    this._emitLog();
    return success;
  }
  destroy(error) {
    this.socket.destroy(error);
  }
  _writableNeedCheck() {
    if(!this.writableCheckTimer) {
      this.writableCheckTimer = setInterval(() => {
        this._writableCheck();
      }, 100)
    }
  }
  _writableCheck() {
    this._emitLog();
    if(!this.socket.writableLength) {
      clearInterval(this.writableCheckTimer);
      this.writableCheckTimer = null;
    }
  }
  _gotReadClient() {
    this.socket.on('readable', () => {
      if(!this._paused) this._continueRead();
    })
  }
  _continueRead() {
    let data;
    try {
      while((data = this.socket.read())!==null) {
        this._sendReadable(data);
      }
    } catch (error) {
      this._log('readable errored: '+error.stack);
    }
  }
}

const registerSocketLogs = (socket, name, itemMetadata) => {
  if(process.env.FULLSOCKETLOGS)
    return new SocketAnalyzer(socket, name, itemMetadata);
  if(process.env.SENDLOGS) {
    const logSender = registerLogSender(false, name, itemMetadata);
    let statusSent = [];
    setInterval(() => {
      let status = [
        socket.read
          ? socket.readable
            ? socket.isPaused()
              ? 'paused'
              : 'on'
            : 'ended'
          : '',
        socket.write
          ? socket.writable
            ? socket.writableNeedDrain
              ? 'overflow'
              : 'on'
            : 'ended'
          : '',
        socket.bytesWritten,
        socket.writableLength,
        socket.bytesRead,
        socket.readableLength,
      ];
      if(status.some((i,ii) => statusSent[ii]!==i))
        logSender.status(...status);
      statusSent = status;
    }, 500)
    socket.setItemMetadata = (metadata) => logSender.itemMetadata = metadata;
    return socket;
  }
  socket.setItemMetadata = () => {};
  return socket;
}


module.exports = registerSocketLogs;


/*
const LogSender = require('./logSender');
const events = require('events');

const registerSocketLogs = (socket) => {
  const logSender = new LogSender(false);
  let statusSent = [];
  setInterval(() => {
    let status = [
      socket.read
        ? socket.readable
          ? socket.isPaused()
            ? 'paused'
            : 'on'
          : 'off'
        : '',
      socket.write
        ? socket.writable
          ? socket.writableNeedDrain
            ? 'overflow'
            : 'on'
          : 'off'
        : '',
      socket.bytesWritten,
      socket.writableLength,
      socket.bytesRead,
      socket.readableLength,
    ];
    if(status.some((i,ii) => statusSent[ii]!==i))
      logSender.status({}, ...status);
    statusSent = status;
  }, 10)
}

module.exports = registerSocketLogs;
*/

/*
const stream = require('stream');
const events = require('events');
const Logger = require('./logger');

const lines = [];

const logger = new Logger(() => lines, 100);

const wait = (ms) => new Promise(res => setTimeout(res, ms));

class SocketLogger extends events.EventEmitter {
  constructor(socket, metadata) {
    super();
    this.metadata = metadata;
    this.status = {
      bytesWritten: 0,
      bytesSending: 0,
      bytesReceived: 0,
      read: socket.read
        ? socket.readable
          ? socket.isPaused()
            ? 'paused'
            : 'on'
          : 'off'
        : '',
      write: socket.write
        ? socket.writable
          ? socket.writableNeedDrain
            ? 'overflow'
            : 'on'
          : 'off'
        : '',
    }
    this.socket = socket;
    this.on('newListener', e => {
      if(!this.listenerCount(e)) {
        this.socket.on(e, (...args) => {
          switch(e) {
            case 'drain':
              this.updateStatus({write: 'on'});
              break;
            case 'close':
              this.updateStatus({write: 'closed'});
              break;

            case 'end':
              this.updateStatus({read: 'ended'});
              break;
            case 'pause':
              this.updateStatus({read: 'paused'});
              logger.log('paused');
              break;
            case 'resume':
              logger.log('resume called');
              this.updateStatus({read: 'on'});
              break;

            case 'data':
              this.updateStatus({bytesReceived: this.status.bytesReceived + args[0].length});
              break;
          }
          this.emit(e, ...args)
        });
      }
    })
    this.on('removeListener', e => {
      if(!this.listenerCount(e)) {
        this.socket.removeAllListeners(e);
      }
    })
    this.on('end', () => {});
    this.on('pause', () => {});
    this.on('resume', () => {});
    this.on('close', () => {});
    this.on('drain', () => {});
  }
  updateStatus(status) {
    if(this.status.read==='paused' && status.read==='on') {
      logger.log(this.status.read, status.read, 'STATUS UDPATE', new Error().stack);
    }
    this.status = {...this.status, ...status};
    if(this.sendInterval) {
      this.needsSending = true;
      // logger.log('\n', 'triggered by', new Error().stack.split('\n').splice(1, 3).join('\n'), status, '\n')
    } else {
      this.sendStatus();
      this.sendInterval = setInterval(() => {
        if(this.needsSending) {
          this.sendStatus();
        } else {
          clearInterval(this.sendInterval);
          this.sendInterval = null;
        }
      }, 100)
    }
  }
  sendStatus() {
    this.needsSending = false;
    // lines[0] = `[${this.status.read} ${this.socket.readableLength} ${this.status.bytesReceived} ==> ${this.socket.writableLength} ${this.status.bytesSending}/${this.status.bytesWritten} ${this.status.write}]`;
    logger.log(`[${this.status.read} ${this.socket.readableLength} ${this.status.bytesReceived} ==> ${this.socket.writableLength} ${this.status.bytesSending}/${this.status.bytesWritten} ${this.status.write}]`);
    // logger.log(this.status);//, new Error().stack.split('\n').splice(1, 3).join('\n'));
  }
  pipe(writable) {
    this.on('data', d => {
      const ok = writable.write(d);
      logger.log('\x1b[101m'+writable.writableLength+' '+writable.writableNeedDrain+' '+ok+'\x1b[m');
      if(!ok)
        this.pause();
    })
    writable.on('drain', () => {
      logger.log('drainedddd');
      this.resume();
    })
    return writable;
  }
  triggerWritableChecker() {
    clearInterval(this.writableChecker);
    this.writableChecker = setInterval(() => {
      if(this.status.bytesSending !== this.socket.writableLength)
        this.updateStatus({bytesSending: this.socket.writableLength});
      if(!this.socket.writableLength) {
        clearInterval(this.writableChecker);
      }
    }, 100);
  }
  write(...options) {
    const ok = this.socket.write(...options);
    this.updateStatus({bytesSending: this.socket.writableLength, bytesWritten: this.status.bytesWritten + options[0].length, write: ok ? 'on' : 'overflow'})
    this.triggerWritableChecker();
    return ok;
  }
  read(...options) {
    return this.socket.read(...options);
  }
  destroy(...options) {
    return this.socket.destroy(...options);
  }
  pause(...options) {
    logger.log('pause called');
    return this.socket.pause(...options);
  }
  resume(...options) {
    logger.log('resume calleddd');
    return this.socket.resume(...options);
  }
  end(...options) {
    return this.socket.end(...options);
  }
}


// ptRead -> [pt] -> ptWrite


if(require.main === module) {
  const main = async() => {
    const fs = await import('fs');
    const pt = new SocketLogger(new stream.PassThrough({highWaterMark: 8}));
    pt.on('readable', () => {
      logger.log(pt.readableLength);
    })
    pt.write('dfdf');
    await wait(100);
    pt.write('dfdf');
    await wait(100);
    pt.write('dfdf');
    await wait(100);
    pt.write('dfdf');
    await wait(100);
    pt.write('dfdf');
    await wait(100);

  }

  main();
}
*/
