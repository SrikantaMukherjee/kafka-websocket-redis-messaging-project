'use strict';
const http = require('http');
const net = require('net');
const crypto = require('crypto');

process.chdir('/sessions/clever-focused-tesla/mnt/messaging-project-at-scale/backend');
const { KafkaCluster, RedisStore, partitionForUserId } = require('./kafka-simulation');
const { WSServer } = require('./websocket-server');

const PORT = 3001, TOPIC = 'chat.messages', NUM_PARTITIONS = 16, CONSUMER_GROUP = 'chat-consumers';
const kafka = new KafkaCluster({ numPartitions: NUM_PARTITIONS, brokers: 3 });
const redis = new RedisStore();
kafka.createTopic(TOPIC, NUM_PARTITIONS);
const connections = new Map(), userProfiles = new Map();
const send = (ws, o) => { try { ws.send(JSON.stringify(o)); } catch (e) {} };
const bcast = o => { const m = JSON.stringify(o); for (const ws of connections.values()) try { ws.send(m); } catch (_) {} };

// Consumer loop
setInterval(() => {
  for (let p = 0; p < NUM_PARTITIONS; p++) {
    const recs = kafka.consume(TOPIC, p, CONSUMER_GROUP);
    for (const rec of recs) {
      const frame = rec.value;
      const msg = (frame && typeof frame === 'object' && frame.value) ? frame.value : frame;
      if (msg === null || msg === undefined || !msg.recipientId) continue;
      const rws = connections.get(msg.recipientId);
      const e2e = Date.now() - msg._producedAt;
      if (rws) send(rws, { type: 'message', content: msg.content, fromUsername: msg.fromUsername, _meta: { e2eLatencyMs: e2e, partitionId: p, offset: rec.offset } });
      const sws = connections.get(msg.fromUserId);
      if (sws) send(sws, { type: 'delivery_ack', e2eLatencyMs: e2e, partitionId: p, offset: rec.offset });
      bcast({ type: 'arch_trace', partitionId: p, offset: rec.offset, e2eLatencyMs: e2e, fromUserId: msg.fromUserId, toUserId: msg.recipientId, messageId: msg.messageId, stages: {} });
    }
  }
}, 20);

setInterval(() => bcast({
  type: 'stats', kafka: kafka.getStats(),
  redis: { avgLookupLatencyUs: redis.avgLookupLatencyUs(), onlineUsers: redis.getOnlineUsers().length },
  connections: connections.size
}), 1000);

function handleHttp(req, res) {
  const url = new URL(req.url, 'http://localhost');
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  res.setHeader('Content-Type', 'application/json');
  if (req.method === 'OPTIONS') { res.writeHead(204); res.end(); return; }
  if (req.method === 'POST' && url.pathname === '/api/register') {
    let b = ''; req.on('data', d => b += d); req.on('end', () => {
      const { username } = JSON.parse(b);
      const userId = 'u_' + crypto.createHash('md5').update(username.toLowerCase()).digest('hex').slice(0, 8);
      const partitionId = partitionForUserId(userId, NUM_PARTITIONS);
      if (userProfiles.has(userId) === false) userProfiles.set(userId, { userId, username, registeredAt: Date.now(), partitionId });
      res.writeHead(200); res.end(JSON.stringify({ userId, username, partitionId }));
    }); return;
  }
  if (req.method === 'GET' && url.pathname === '/api/users') {
    res.writeHead(200); res.end(JSON.stringify([...userProfiles.values()].map(u => ({ ...u, online: redis.isOnline(u.userId) }))));
    return;
  }
  if (req.method === 'GET' && url.pathname === '/api/stats') {
    res.writeHead(200); res.end(JSON.stringify({ kafka: kafka.getStats(), redis: { avgLookupLatencyUs: redis.avgLookupLatencyUs(), onlineUsers: redis.getOnlineUsers().length }, connections: connections.size }));
    return;
  }
  if (req.method === 'GET' && url.pathname === '/api/partitions') {
    const t = kafka.getTopic(TOPIC);
    const ps = t.partitions.map(p => ({ id: p.id, messages: p.highWatermark, users: [...userProfiles.values()].filter(u => u.partitionId === p.id).map(u => u.username) }));
    res.writeHead(200); res.end(JSON.stringify(ps)); return;
  }
  res.writeHead(404); res.end(JSON.stringify({ error: 'not found' }));
}

function handleWs(ws, raw) {
  let msg; try { msg = JSON.parse(raw); } catch (e) { return; }
  if (msg.type === 'auth') {
    const { userId, username } = msg;
    const partitionId = partitionForUserId(userId, NUM_PARTITIONS);
    if (userProfiles.has(userId) === false) userProfiles.set(userId, { userId, username, registeredAt: Date.now(), partitionId });
    redis.registerUser(userId, partitionId, ws.id);
    connections.set(userId, ws); ws.userId = userId; ws.username = username;
    send(ws, { type: 'auth_ok', userId, username, partitionId, sessionId: ws.id, onlineUsers: [...userProfiles.values()].map(u => ({ ...u, online: redis.isOnline(u.userId) })) });
    bcast({ type: 'user_online', userId, username, partitionId });
  } else if (msg.type === 'send_message') {
    const { recipientId, content } = msg;
    if (ws.userId === undefined || ws.userId === null) return;
    if (recipientId === undefined || content === undefined) return;
    const gAt = Date.now(), mid = crypto.randomUUID();
    const t0 = process.hrtime.bigint();
    const pId2 = redis.getPartitionForUser(recipientId) || partitionForUserId(recipientId, NUM_PARTITIONS);
    const rUs = Number(process.hrtime.bigint() - t0) / 1000;
    const t1 = process.hrtime.bigint();
    const result = kafka.produce(TOPIC, recipientId, { messageId: mid, fromUserId: ws.userId, fromUsername: ws.username, recipientId, content, timestamp: Date.now(), _producedAt: Date.now(), _gatewayInAt: gAt, _redisLookupUs: rUs, _produceLatencyUs: 0 });
    const kUs = Number(process.hrtime.bigint() - t1) / 1000;
    send(ws, { type: 'send_ack', messageId: mid, partitionId: result.partitionId, offset: result.offset, redisLookupUs: rUs.toFixed(2), kafkaWriteUs: kUs.toFixed(2), produceLatencyUs: result.produceLatencyUs.toFixed(2) });
  }
}

const server = http.createServer(handleHttp);
const wss = new WSServer(server);
wss.on('connection', (ws, req) => {
  ws.on('message', raw => handleWs(ws, raw));
  ws.on('close', () => {
    if (ws.userId) { redis.unregisterUser(ws.userId); connections.delete(ws.userId); bcast({ type: 'user_offline', userId: ws.userId, username: ws.username }); }
  });
});
server.listen(PORT, '0.0.0.0', () => { console.log('SERVER_READY'); runTests(); });

// ─── HTTP helper ───────────────────────────────────────────────
function hFetch(url, opts) {
  opts = opts || {};
  return new Promise((resolve, reject) => {
    const u = new URL(url);
    const o = { host: u.hostname, port: parseInt(u.port) || 80, path: u.pathname + (u.search || ''), method: opts.method || 'GET', headers: opts.headers || {} };
    const req = http.request(o, r => { let d = ''; r.on('data', c => d += c); r.on('end', () => resolve({ status: r.statusCode, json: () => JSON.parse(d) })); });
    req.on('error', reject);
    if (opts.body) req.write(opts.body);
    req.end();
  });
}

// ─── WS client helper ─────────────────────────────────────────
function wsConnect(port, userId, username) {
  return new Promise((resolve, reject) => {
    const key = crypto.randomBytes(16).toString('base64');
    const sock = net.connect(port, '127.0.0.1');
    let hdrBuf = '', hsDone = false, received = [], dataBuf = Buffer.alloc(0);
    sock.write('GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: ' + key + '\r\nSec-WebSocket-Version: 13\r\n\r\n');
    function sendWs(obj) {
      const payload = Buffer.from(JSON.stringify(obj));
      const mask = crypto.randomBytes(4);
      let hdr;
      if (payload.length < 126) { hdr = Buffer.alloc(6); hdr[0] = 0x81; hdr[1] = 0x80 | payload.length; mask.copy(hdr, 2); }
      else { hdr = Buffer.alloc(8); hdr[0] = 0x81; hdr[1] = 0x80 | 126; hdr.writeUInt16BE(payload.length, 2); mask.copy(hdr, 4); }
      const m = Buffer.from(payload); for (let i = 0; i < m.length; i++) m[i] ^= mask[i % 4];
      sock.write(Buffer.concat([hdr, m]));
    }
    sock.on('data', data => {
      if (hsDone === false) {
        hdrBuf += data.toString('binary');
        if (hdrBuf.includes('\r\n\r\n')) { hsDone = true; sendWs({ type: 'auth', userId, username }); }
      } else {
        dataBuf = Buffer.concat([dataBuf, data]);
        let off = 0;
        while (off + 2 <= dataBuf.length) {
          const b1 = dataBuf[off + 1] & 0x7F; let pLen = b1, hLen = 2;
          if (b1 === 126) { if (off + 4 > dataBuf.length) break; pLen = dataBuf.readUInt16BE(off + 2); hLen = 4; }
          if (off + hLen + pLen > dataBuf.length) break;
          const pl = dataBuf.slice(off + hLen, off + hLen + pLen);
          try { const m2 = JSON.parse(pl.toString()); received.push(m2); if (m2.type === 'auth_ok') resolve({ sock, sendWs, received }); } catch (_) {}
          off += hLen + pLen;
        }
        dataBuf = dataBuf.slice(off);
      }
    });
    sock.on('error', reject);
    setTimeout(() => reject(new Error('timeout')), 3000);
  });
}

// ─── Test runner ──────────────────────────────────────────────
async function runTests() {
  let pass = 0, fail = 0;
  const ok = (lbl, cond, detail) => { if (cond) { console.log('  PASS:', lbl); pass++; } else { console.log('  FAIL:', lbl, detail || ''); fail++; } };
  const wait = ms => new Promise(r => setTimeout(r, ms));

  console.log('\n=== HTTP API Tests ===');
  let r;

  r = await hFetch('http://localhost:3001/api/stats');
  ok('GET /api/stats 200', r.status === 200);
  const s = r.json();
  ok('16 partitions', s.kafka.numPartitions === 16);
  ok('3 brokers', s.kafka.brokers === 3);

  r = await hFetch('http://localhost:3001/api/register', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ username: 'Alice' }) });
  ok('register Alice 200', r.status === 200);
  const alice = r.json();
  ok('Alice userId prefix', alice.userId && alice.userId.startsWith('u_'));
  ok('Alice partition 0-15', alice.partitionId >= 0 && alice.partitionId < 16);
  console.log('    Alice:', alice.userId, '-> P' + alice.partitionId);

  r = await hFetch('http://localhost:3001/api/register', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ username: 'Bob' }) });
  ok('register Bob 200', r.status === 200);
  const bob = r.json();
  ok('Bob partition differs from Alice (murmur2)', alice.partitionId !== bob.partitionId);
  console.log('    Bob:  ', bob.userId, '-> P' + bob.partitionId);

  r = await hFetch('http://localhost:3001/api/users');
  ok('GET /api/users 2 users', r.json().length === 2);

  r = await hFetch('http://localhost:3001/api/partitions');
  ok('GET /api/partitions 16 entries', r.json().length === 16);

  console.log('\n=== WebSocket + E2E Message Flow ===');

  const cA = await wsConnect(3001, alice.userId, 'Alice');
  const aA = cA.received.find(m => m.type === 'auth_ok');
  ok('Alice auth_ok', aA !== undefined);
  ok('Alice correct partition', aA && aA.partitionId === alice.partitionId);
  ok('Alice has sessionId', aA && aA.sessionId && aA.sessionId.length > 0);
  ok('Alice auth_ok includes onlineUsers list', aA && Array.isArray(aA.onlineUsers));

  const cB = await wsConnect(3001, bob.userId, 'Bob');
  const aB = cB.received.find(m => m.type === 'auth_ok');
  ok('Bob auth_ok', aB !== undefined);
  ok('Bob correct partition', aB && aB.partitionId === bob.partitionId);

  // Alice sends to Bob
  cA.sendWs({ type: 'send_message', recipientId: bob.userId, content: 'Hello Bob from Alice' });
  await wait(200);

  const ack = cA.received.find(m => m.type === 'send_ack');
  ok('Alice send_ack received', ack !== undefined);
  ok('send_ack partitionId valid (0-15)', ack && ack.partitionId >= 0 && ack.partitionId < 16);
  ok('send_ack offset is 0 (first msg)', ack && ack.offset === 0);
  ok('send_ack has redisLookupUs', ack && parseFloat(ack.redisLookupUs) >= 0);
  ok('send_ack has kafkaWriteUs', ack && parseFloat(ack.kafkaWriteUs) >= 0);
  console.log('    Redis lookup:', ack && ack.redisLookupUs, 'us | Kafka write:', ack && ack.kafkaWriteUs, 'us | Produce:', ack && ack.produceLatencyUs, 'us');

  const bMsg = cB.received.find(m => m.type === 'message');
  ok('Bob receives the message', bMsg !== undefined);
  ok('Message content correct', bMsg && bMsg.content === 'Hello Bob from Alice');
  ok('Message routed to Bob partition', bMsg && bMsg._meta && bMsg._meta.partitionId === bob.partitionId);
  ok('E2E latency >= 0', bMsg && bMsg._meta && bMsg._meta.e2eLatencyMs >= 0);
  console.log('    E2E:', bMsg && bMsg._meta && bMsg._meta.e2eLatencyMs, 'ms | P' + (bMsg && bMsg._meta && bMsg._meta.partitionId), '@offset', bMsg && bMsg._meta && bMsg._meta.offset);

  const dAck = cA.received.find(m => m.type === 'delivery_ack');
  ok('Alice gets delivery_ack', dAck !== undefined);
  ok('delivery_ack has e2eLatencyMs', dAck && dAck.e2eLatencyMs >= 0);

  // Bob replies to Alice
  cB.sendWs({ type: 'send_message', recipientId: alice.userId, content: 'Hi Alice doing great' });
  await wait(200);
  const aMsg = cA.received.find(m => m.type === 'message');
  ok('Alice receives Bob reply', aMsg !== undefined);
  ok('Reply routed to Alice partition', aMsg && aMsg._meta && aMsg._meta.partitionId === alice.partitionId);
  console.log('    Reply E2E:', aMsg && aMsg._meta && aMsg._meta.e2eLatencyMs, 'ms | P' + alice.partitionId);

  const tr = cA.received.find(m => m.type === 'arch_trace') || cB.received.find(m => m.type === 'arch_trace');
  ok('arch_trace broadcast received', tr !== undefined);
  ok('arch_trace has valid partitionId', tr && tr.partitionId >= 0);

  console.log('\n=== Results:', pass, 'passed,', fail, 'failed ===');
  if (fail === 0) console.log('ALL TESTS PASSED');
  cA.sock.destroy(); cB.sock.destroy(); server.close();
  process.exit(fail > 0 ? 1 : 0);
}
