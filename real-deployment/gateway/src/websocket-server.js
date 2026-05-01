/**
 * websocket-server.js
 *
 * Pure Node.js WebSocket server implementation
 * (RFC 6455 compliant, no external deps)
 */

'use strict';

const { EventEmitter } = require('events');
const crypto = require('crypto');
const net = require('net');

const WS_MAGIC = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

// Opcodes
const OP_CONT  = 0x0;
const OP_TEXT  = 0x1;
const OP_BIN   = 0x2;
const OP_CLOSE = 0x8;
const OP_PING  = 0x9;
const OP_PONG  = 0xA;

class WSSocket extends EventEmitter {
  constructor(socket) {
    super();
    this.socket = socket;
    this.id = crypto.randomUUID();
    this.readyState = 1; // OPEN
    this._fragments = [];
    socket.on('data', data => this._handleData(data));
    socket.on('close', () => { this.readyState = 3; this.emit('close'); });
    socket.on('error', err => this.emit('error', err));
  }

  send(data) {
    if (this.readyState !== 1) return;
    const payload = Buffer.isBuffer(data) ? data : Buffer.from(data, 'utf8');
    const opcode = Buffer.isBuffer(data) ? OP_BIN : OP_TEXT;
    this.socket.write(this._frame(opcode, payload));
  }

  close(code = 1000, reason = '') {
    if (this.readyState !== 1) return;
    this.readyState = 2;
    const payload = Buffer.alloc(2 + reason.length);
    payload.writeUInt16BE(code, 0);
    payload.write(reason, 2, 'utf8');
    this.socket.write(this._frame(OP_CLOSE, payload));
    this.socket.end();
  }

  _frame(opcode, payload) {
    const len = payload.length;
    let header;
    if (len < 126) {
      header = Buffer.alloc(2);
      header[0] = 0x80 | opcode;
      header[1] = len;
    } else if (len < 65536) {
      header = Buffer.alloc(4);
      header[0] = 0x80 | opcode;
      header[1] = 126;
      header.writeUInt16BE(len, 2);
    } else {
      header = Buffer.alloc(10);
      header[0] = 0x80 | opcode;
      header[1] = 127;
      header.writeBigUInt64BE(BigInt(len), 2);
    }
    return Buffer.concat([header, payload]);
  }

  _handleData(data) {
    let offset = 0;
    while (offset < data.length) {
      if (offset + 2 > data.length) break;
      const byte0 = data[offset];
      const byte1 = data[offset + 1];
      const fin    = (byte0 & 0x80) !== 0;
      const opcode = byte0 & 0x0F;
      const masked = (byte1 & 0x80) !== 0;
      let payloadLen = byte1 & 0x7F;
      offset += 2;

      if (payloadLen === 126) {
        if (offset + 2 > data.length) break;
        payloadLen = data.readUInt16BE(offset);
        offset += 2;
      } else if (payloadLen === 127) {
        if (offset + 8 > data.length) break;
        payloadLen = Number(data.readBigUInt64BE(offset));
        offset += 8;
      }

      let maskKey = null;
      if (masked) {
        if (offset + 4 > data.length) break;
        maskKey = data.slice(offset, offset + 4);
        offset += 4;
      }

      if (offset + payloadLen > data.length) break;
      let payload = data.slice(offset, offset + payloadLen);
      offset += payloadLen;

      if (masked && maskKey) {
        payload = Buffer.from(payload);
        for (let i = 0; i < payload.length; i++) {
          payload[i] ^= maskKey[i % 4];
        }
      }

      if (opcode === OP_PING) {
        this.socket.write(this._frame(OP_PONG, payload));
        continue;
      }
      if (opcode === OP_CLOSE) {
        this.close(1000);
        continue;
      }
      if (opcode === OP_CONT || opcode === OP_TEXT || opcode === OP_BIN) {
        this._fragments.push(payload);
        if (fin) {
          const full = Buffer.concat(this._fragments);
          this._fragments = [];
          if (opcode === OP_TEXT || this._lastOpcode === OP_TEXT) {
            this.emit('message', full.toString('utf8'));
          } else {
            this.emit('message', full);
          }
          this._lastOpcode = null;
        } else {
          this._lastOpcode = opcode;
        }
      }
    }
  }
}

class WSServer extends EventEmitter {
  constructor(httpServer) {
    super();
    httpServer.on('upgrade', (req, socket, head) => {
      if (req.headers['upgrade']?.toLowerCase() !== 'websocket') {
        socket.destroy();
        return;
      }
      const key = req.headers['sec-websocket-key'];
      if (!key) { socket.destroy(); return; }

      const accept = crypto
        .createHash('sha1')
        .update(key + WS_MAGIC)
        .digest('base64');

      socket.write(
        'HTTP/1.1 101 Switching Protocols\r\n' +
        'Upgrade: websocket\r\n' +
        'Connection: Upgrade\r\n' +
        `Sec-WebSocket-Accept: ${accept}\r\n` +
        '\r\n'
      );

      const ws = new WSSocket(socket);
      ws.upgradeReq = req;
      this.emit('connection', ws, req);
    });
  }
}

module.exports = { WSServer, WSSocket };
