const { Buffer } = require('buffer');

/*
class Div {
  constructor({bgColor, fgColor, direction, width, height}={}){
    this.bgColor = bgColor;
    this.fgColor = fgColor;
    this.direction = direction;
  }
  push(...children) {
    this.children.push(...children);
    this.calculate();
  }
  calculate(h, w) {
    const max = this.direction === 'row' ? w : h;
    const fills = this.children.filter(i => i.width==='fill')
    const nonFills = this.children.filter(i => i.width!=='fill')
    const fillTotal = fills.reduce((a,i) => a+i.length, 0);
    const nonFillTotal = nonFills.reduce((a,i) => a+i.length, 0);
    const left = max - nonFillTotal;
    this.lengths = [];
    let progress = 0;
    for(const i of this.children) {
      const length = i.width==='fill' ? Math.max(Math.floor(i.length / fillTotal * left), i.minWidth ?? 1) : i.length;
      if(progress + length > process.stdout.columns) {
        this.lengths.push(process.stdout.columns - progress);
        break;
      }
      progress += length;
    }
  }
  get length() {
    return typeof this.width === 'number' ? this.width : this.text.length;
  }
  rendered() {
    const rendered = this.texts.map((i,ii) => i.rendered(this.lengths[ii] || 0)).join('');
    return rendered;
  }
}
*/

class Line {
  texts = [];
  lengths = [];
  needCalculation = true;
  push(...text) {
    this.texts.push(...text);
    this.needCalculation = true;
    return this;
  }
  calculate() {
    const fills = this.texts.filter(i => i.width==='fill')
    const nonFills = this.texts.filter(i => i.width!=='fill')
    const fillTotal = fills.reduce((a,i) => a+i.length, 0);
    const nonFillTotal = nonFills.reduce((a,i) => a+i.length, 0);
    const left = process.stdout.columns - nonFillTotal;
    this.lengths = [];
    let progress = 0;
    for(const i of this.texts) {
      const length = i.width==='fill' ? Math.max(Math.floor(i.length / fillTotal * left), i.minWidth ?? 1) : i.length;
      if(progress + length > process.stdout.columns) {
        this.lengths.push(process.stdout.columns - progress);
        break;
      }
      this.lengths.push(length);
      progress += length;
    }
    this.needCalculation = false;
    this.texts.forEach(i => i.needCalculation = false);
  }
  rendered() {
    if(this.needCalculation || this.texts.find(i => i.needCalculation)) this.calculate();
    const rendered = this.texts.map((i,ii) => i.rendered(this.lengths[ii] || 0)).join('');
    return rendered;
  }
}

class Text {
  constructor(text, {width, textAlign, bgColor, fgColor, minWidth}={width: 'fit', textAlign: 'left'}) {
    this.width = width;
    this.minWidth = minWidth;
    this.text = text;
    this.fgColor = fgColor || 39;
    this.bgColor = bgColor || 49;
    this.textAlign = textAlign;
  }
  setBgColor(index) {
    this.bgColor = index;
    return this;
  }
  setFgColor(index) {
    this.fgColor = index;
    return this;
  }
  updateText(text) {
    this.text = text;
    this.needCalculation = true;
  }
  get length() {
    return typeof this.width === 'number' ? this.width : this.text.length;
  }
  rendered(length) {
    let text;
    if(this.text.length > length) {
      if(length > 3)
        text = this.text.substring(0, length-3)+'...'
      else
        text = this.text.substring(0, length)
    } else if(this.textAlign==='center') {
      text = new Array(Math.floor((length-this.text.length)/2)).fill(' ').join('')+this.text+new Array(Math.ceil((length-this.text.length)/2)).fill(' ').join('')
    } else if(this.textAlign==='right') {
      text = this.text.padStart(length, ' ');
    } else {
      text = this.text.padEnd(length, ' ');
    }
    return '\x1b['+this.fgColor+';'+this.bgColor+'m'+text+'\x1b[39;49m'
  }
}

class Logger {
  static socketData(socket) {
    return `${socket.readyState} out: \x1b[1m${socket.bytesWritten}\x1b[m p-out: \x1b[1m${socket.writableLength}\x1b[m${socket.writableNeedDrain?' \x1b[41mFULL\x1b[m':''} in: \x1b[1m${socket.bytesRead}\x1b[m p-in: \x1b[1m${socket.readableLength}\x1b[m ${socket.isPaused()?'\x1b[46mPAUSED\x1b[m':''}`
  }
  static Text(...args) {
    return new Text(...args);
  }
  static Line(...args) {
    return new Line(...args);
  }
  normalLogLines = [];
  footerLines = [];
  constructor(gap=1000, tags={}) {
    this.lineCount = 0;
    this.tags = tags;
    this.gap = gap;
    process.stdout.on('resize', () => {
      this.normalLogLines.forEach(i => i.needCalculation = true);
      this.footerLines.forEach(i => i.needCalculation = true);
    })
    process.stdin.setRawMode(true);
    process.stdin.on('data', (d) => {
      if(d[0]===3) {
        process.stdin.setRawMode(false);
        clearTimeout(this.timeout);
        process.stdout.cursorTo(0, 0)
        process.stdout.write('\x1b[39;49m\x1b[0J');
        process.stdout.cursorTo(0, 1)
        console.log('\x1b[31mRemember, you chose to end this.\x1b[39m\n');
        process.exit(1);
      }
    })
    this.timeout = setTimeout(() => {
      this.render();
    }, gap);
    process.stdout.write(new Array(process.stdout.rows-1).fill('\n').join(''))
  }
  log(...items) {
    let item = [];
    item.push(new Text(new Date().toISOString().split('T')[1], {fgColor: 90}))
    for(const i of items) {
      if(i instanceof Text) {
        item.push(i);
      } else if(typeof i === 'string') {
        let next, previous = -1;
        while((next = i.indexOf('\n', next+1)) > -1) {
          item.push(new Text(i.substring(previous+1, next)));
          this.newLine(...item)
          item = [];
          previous = next;
        }
        item.push(new Text(i.substring(previous+1, i.length)));
      } else {
        item.push(new Text(JSON.stringify(i)));
      }
    }
    this.newLine(...item)
  }
  newLine(...items) {
    const newLine = new Line();
    newLine.push(...items.reduce((a,i) => [...a, ...(a.length ? [new Text('', {width: 1})] : []), i], []))
    this.normalLogLines.push(newLine);
  }
  spliceFooter(index, deleteCount, ...newItems) {
    this.footerLines.splice(index, deleteCount, ...newItems);
  }
  async render() {
    process.stdout.cursorTo(0, 0)
    // process.stdout.write(new Array);
    await new Promise(res => process.stdout.clearScreenDown(res));
    process.stdout.write(this.normalLogLines.slice(-process.stdout.rows + this.footerLines.length + 1).map(i => i.rendered()).join('\n'))
    process.stdout.cursorTo(0, process.stdout.rows - this.footerLines.length);
    process.stdout.write(this.footerLines.map(i => i.rendered()).join('\n'))
    this.timeout = setTimeout(() => this.render(), this.gap);
  }
}

module.exports = Logger;


if(require.main === module) {
  const test = async() => {
    const logger = new Logger(100);
    const texts = {
      hour: new Text('', {width: 3, bgColor: 41, fgColor: 30}),
      min: new Text('', {width: 3}),
      sec: new Text('', {width: 3}),
    }
    logger.spliceFooter(
      0, 0,
      new Line().push(
        texts.hour,
        new Text(':'),
        texts.min,
        new Text(':'),
        texts.sec
      ),
      new Line().push(
        new Text(new Date().getFullYear()+''),
        new Text('/'),
        new Text(new Date().getMonth()+''),
        new Text('/'),
        new Text(new Date().getDate()+''),
      ),
    )
    setInterval(() => {
      const now = new Date();
      texts.sec.updateText(now.getSeconds()+'')
      texts.min.updateText(now.getMinutes()+'')
      texts.hour.updateText(now.getHours()+'')
      logger.log('Something is wrong', {a: Math.random().toFixed(4), b: logger.normalLogLines.length});
    }, 200)
  }

  const test1 = async() => {
    process.stdin.setRawMode(true)
    const lines = ['STARTLINE'];
    const footerLines = [];
    const listener = d => {
      if(d[0]===3) {
        process.stdout.write('\n\x1b[41mYou chose this.\x1b[m\n\n');
        process.exit(1);
      } else
        lines.push('got: '+d.toString('hex')+' '+d.toString());
    }
    process.stdin.on('data', listener)
    process.stdout.write(new Array(process.stdout.rows-1).fill('\n').join(''))
    // process.stdout.moveCursor(process.stdout.columns, process.stdout.rows);
    lines.push(new Array(process.stdout.columns-10).fill('').map((_,i) => i%10).join(''));
    lines.push('hey');
    footerLines.push('footer line 1')
    footerLines.push('footer line 2')
    footerLines.push('footer line 3')
    setInterval(() => {
      process.stdout.cursorTo(0, 0)
      process.stdout.write('\x1b[39;49m\x1b[0J');
      process.stdout.cursorTo(0, 0)
      process.stdout.write(lines.slice(-footerLines.length+1).map(i => i.substring(0, process.stdout.columns)).join('\n'))
      process.stdout.cursorTo(0, process.stdout.rows - footerLines.length);
      process.stdout.write(footerLines.map(i => i.substring(0, process.stdout.columns)).join('\n'))
    }, 100);
  }

  test();
}
