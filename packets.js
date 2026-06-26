const stream = require('stream');
const fs = require('fs');

const CODEMAP = new Map([
  [1, 'REGISTER'],
  [2, 'REGISTERED'],
  [3, 'DISCONNECT'],
  [4, 'CONNECT'],
  [5, 'CONTINUE'],
  [6, 'PAUSE'],
  [7, 'DATA'],
]);
const INVCODEMAP = new Map(CODEMAP.entries().map(([k,v]) => [v, k]));


const parse = (bytes) => {
  if(bytes.length<4) return;
  const codeValue = bytes.readInt8(0);
  const connectionId = bytes.readUint8(1);
  const bodyLength = bytes.readUint16BE(2);
  if(bytes.length < bodyLength+4) {
    return;
  }
  return {code: CODEMAP.get(codeValue), connectionId, body: bytes.subarray(4, 4+bodyLength), end: 4+bodyLength};
}

const compile = ({code, connectionId, body}) => {
  let i=0;
  let out = Buffer.from([]);
  body = body || Buffer.allocUnsafe(0);
  while(i<=body.length) {
    const length = Math.min(body.length-i, 65535);
    out = Buffer.concat([
      out,
      Buffer.from([
        INVCODEMAP.get(code),
        connectionId,
        length >> 8,
        length & 255,
      ]),
      body?.subarray(i, i+length) || Buffer.allocUnsafe(0)
    ]);
    i+=65535;
  }
  return out;
}

class IncomingParseStream extends stream.Transform {
  buffer = Buffer.from([]);
  constructor() {
    super({readableObjectMode: true})
  }
  _transform(chunk, _enc, callback) {
    try {
      this.buffer = Buffer.concat([this.buffer, chunk]);
      let out;
      while((out = parse(this.buffer))) {
        this.push(out);
        this.buffer = this.buffer.subarray(out.end, this.buffer.length);
      }
      callback(null);
    } catch (error) {
      callback(error);
    }
  }
}


module.exports = { compile, parse, IncomingParseStream };


if(require.main === module) {
  const test = async() => {
    const toSend = Buffer.concat([
      await compile({code: 'CONNECT', connectionId: 255, body: Buffer.from('asasas')}),
      await compile({code: 'CONNECT', connectionId: 38, body: Buffer.from('eseses')}),
    ]);
    const str = new IncomingParseStream();
    str.on('data', data => {
      console.log(data.body.toString());
    })
    str.write(toSend.subarray(0, 2));
    str.write(toSend.subarray(2, toSend.length-2));
    await new Promise((res) => setTimeout(res, 1000))
    str.write(toSend.subarray(toSend.length-2, toSend.length));
  }

  test();
}
