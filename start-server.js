/**
 * start-server.js
 * Run with: node start-server.js
 * Then open frontend/index.html in your browser.
 */
'use strict';

const http   = require('http');
const crypto = require('crypto');
const path   = require('path');
const fs     = require('fs');

const { KafkaCluster, RedisStore, partitionForUserId } = require('./backend/kafka-simulation');
const { WSServer } = require('./backend/websocket-server');

// ── Config ────────────────────────────────────────────────────
const PORT           = 3001;
const TOPIC          = 'chat.messages';
const NUM_PARTITIONS = 16;
const CONSUMER_GROUP = 'chat-consumers';
const POLL_MS        = 20;

// ── Infrastructure ────────────────────────────────────────────
const kafka = new KafkaCluster({ numPartitions: NUM_PARTITIONS, brokers: 3 });
const redis = new RedisStore();
kafka.createTopic(TOPIC, NUM_PARTITIONS);

const connections  = new Map();   // userId -> WSSocket
const userProfiles = new Map();   // userId -> profile
const traceLog     = [];

const send  = (ws, o) => { try { ws.send(JSON.stringify(o)); } catch (e) {} };
const bcast = o => { const m = JSON.stringify(o); for (const ws of connections.values()) try { ws.send(m); } catch (_) {} };

function addTrace(t) { traceLog.unshift(t); if (traceLog.length > 200) traceLog.pop(); }

// ── Consumer loop ─────────────────────────────────────────────
setInterval(() => {
  for (let p = 0; p < NUM_PARTITIONS; p++) {
    const recs = kafka.consume(TOPIC, p, CONSUMER_GROUP);
    for (const rec of recs) {
      const frame = rec.value;
      const msg   = (frame && typeof frame === 'object' && frame.value) ? frame.value : frame;
      if (msg === null || msg === undefined || !msg.recipientId) continue;

      const rws = connections.get(msg.recipientId);
      const e2e = Date.now() - msg._producedAt;

      addTrace({ messageId: msg.messageId, stage: 'consumed', partitionId: p, offset: rec.offset, e2eLatencyMs: e2e, timestamp: Date.now() });

      if (rws) send(rws, {
        type: 'message',
        messageId: msg.messageId,
        fromUserId: msg.fromUserId,
        fromUsername: msg.fromUsername,
        toUserId: msg.recipientId,
        content: msg.content,
        timestamp: msg.timestamp,
        deliveredAt: Date.now(),
        _meta: { partitionId: p, offset: rec.offset, e2eLatencyMs: e2e, produceLatencyUs: msg._produceLatencyUs },
      });

      const sws = connections.get(msg.fromUserId);
      if (sws) send(sws, { type: 'delivery_ack', messageId: msg.messageId, status: rws ? 'delivered' : 'queued', partitionId: p, offset: rec.offset, e2eLatencyMs: e2e });

      bcast({ type: 'arch_trace', messageId: msg.messageId, fromUserId: msg.fromUserId, toUserId: msg.recipientId, partitionId: p, offset: rec.offset, e2eLatencyMs: e2e, stages: { produced: msg._producedAt, gatewayIn: msg._gatewayInAt, redisLookupUs: msg._redisLookupUs, kafkaWriteUs: msg._kafkaWriteUs, consumed: Date.now() } });
    }
  }
}, POLL_MS);

// ── Stats broadcast ───────────────────────────────────────────
setInterval(() => {
  bcast({ type: 'stats', kafka: kafka.getStats(), redis: { avgLookupLatencyUs: redis.avgLookupLatencyUs(), onlineUsers: redis.getOnlineUsers().length }, connections: connections.size, timestamp: Date.now() });
}, 1000);

// ── HTTP handler ──────────────────────────────────────────────
function handleHttp(req, res) {
  const url = new URL(req.url, 'http://localhost');

  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');

  if (req.method === 'OPTIONS') { res.writeHead(204); res.end(); return; }

  // Serve frontend
  if (req.method === 'GET' && (url.pathname === '/' || url.pathname === '/index.html')) {
    const fp = path.join(__dirname, 'frontend', 'index.html');
    fs.readFile(fp, (err, data) => {
      if (err) { res.writeHead(404); res.end('Not found'); return; }
      res.writeHead(200, { 'Content-Type': 'text/html' });
      res.end(data);
    });
    return;
  }

  res.setHeader('Content-Type', 'application/json');

  if (req.method === 'POST' && url.pathname === '/api/register') {
    let b = ''; req.on('data', d => b += d); req.on('end', () => {
      try {
        const { username } = JSON.parse(b);
        if (!username) { res.writeHead(400); res.end(JSON.stringify({ error: 'username required' })); return; }
        const userId      = 'u_' + crypto.createHash('md5').update(username.toLowerCase()).digest('hex').slice(0, 8);
        const partitionId = partitionForUserId(userId, NUM_PARTITIONS);
        if (userProfiles.has(userId) === false) userProfiles.set(userId, { userId, username, registeredAt: Date.now(), partitionId });
        res.writeHead(200); res.end(JSON.stringify({ userId, username, partitionId }));
      } catch (e) { res.writeHead(400); res.end(JSON.stringify({ error: 'bad request' })); }
    }); return;
  }

  if (req.method === 'GET' && url.pathname === '/api/users') {
    res.writeHead(200); res.end(JSON.stringify([...userProfiles.values()].map(u => ({ ...u, online: redis.isOnline(u.userId) })))); return;
  }

  if (req.method === 'GET' && url.pathname === '/api/stats') {
    res.writeHead(200); res.end(JSON.stringify({ kafka: kafka.getStats(), redis: { avgLookupLatencyUs: redis.avgLookupLatencyUs(), onlineUsers: redis.getOnlineUsers().length }, connections: connections.size, recentTraces: traceLog.slice(0, 20) })); return;
  }

  if (req.method === 'GET' && url.pathname === '/api/partitions') {
    const topic = kafka.getTopic(TOPIC);
    const parts = topic.partitions.map(p => ({ id: p.id, messages: p.highWatermark, users: [...userProfiles.values()].filter(u => u.partitionId === p.id).map(u => u.username) }));
    res.writeHead(200); res.end(JSON.stringify(parts)); return;
  }

  res.writeHead(404); res.end(JSON.stringify({ error: 'not found' }));
}

// ── WS handler ────────────────────────────────────────────────
function handleWsMessage(ws, rawMsg) {
  let msg; try { msg = JSON.parse(rawMsg); } catch (e) { return; }

  if (msg.type === 'auth') {
    const { userId, username } = msg;
    if (!userId || !username) return;
    const partitionId = partitionForUserId(userId, NUM_PARTITIONS);
    if (userProfiles.has(userId) === false) userProfiles.set(userId, { userId, username, registeredAt: Date.now(), partitionId });
    redis.registerUser(userId, partitionId, ws.id);
    connections.set(userId, ws); ws.userId = userId; ws.username = username;
    send(ws, { type: 'auth_ok', userId, username, partitionId, sessionId: ws.id, onlineUsers: [...userProfiles.values()].map(u => ({ ...u, online: redis.isOnline(u.userId) })) });
    bcast({ type: 'user_online', userId, username, partitionId });
    console.log('[WS] ' + username + ' online -> P' + partitionId + '  session=' + ws.id.slice(0, 8));

  } else if (msg.type === 'send_message') {
    const { recipientId, content } = msg;
    if (!ws.userId || !recipientId || !content) return;
    const gAt = Date.now(), mid = crypto.randomUUID();
    const t0  = process.hrtime.bigint();
    const pId = redis.getPartitionForUser(recipientId) || partitionForUserId(recipientId, NUM_PARTITIONS);
    const rUs = Number(process.hrtime.bigint() - t0) / 1000;
    const t1  = process.hrtime.bigint();
    const res2 = kafka.produce(TOPIC, recipientId, { messageId: mid, fromUserId: ws.userId, fromUsername: ws.username, recipientId, content, timestamp: Date.now(), _producedAt: Date.now(), _gatewayInAt: gAt, _redisLookupUs: rUs, _produceLatencyUs: 0 });
    const kUs  = Number(process.hrtime.bigint() - t1) / 1000;
    addTrace({ messageId: mid, stage: 'produced', fromUserId: ws.userId, recipientId, partitionId: res2.partitionId, offset: res2.offset, redisLookupUs: rUs, kafkaWriteUs: kUs, timestamp: Date.now() });
    send(ws, { type: 'send_ack', messageId: mid, partitionId: res2.partitionId, offset: res2.offset, redisLookupUs: rUs.toFixed(2), kafkaWriteUs: kUs.toFixed(2), produceLatencyUs: res2.produceLatencyUs.toFixed(2), timestamp: Date.now() });

  } else if (msg.type === 'get_users') {
    send(ws, { type: 'users_list', users: [...userProfiles.values()].map(u => ({ ...u, online: redis.isOnline(u.userId) })) });

  } else if (msg.type === 'ping') {
    send(ws, { type: 'pong', ts: Date.now() });
  }
}

// ── Start ─────────────────────────────────────────────────────
const server = http.createServer(handleHttp);
const wss    = new WSServer(server);

wss.on('connection', (ws, req) => {
  ws.on('message', raw => handleWsMessage(ws, raw));
  ws.on('close', () => {
    if (ws.userId) {
      redis.unregisterUser(ws.userId);
      connections.delete(ws.userId);
      bcast({ type: 'user_offline', userId: ws.userId, username: ws.username });
      console.log('[WS] ' + ws.username + ' offline');
    }
  });
  ws.on('error', err => console.error('[WS] Error:', err.message));
});

server.listen(PORT, '0.0.0.0', () => {
  const lines = [
    '',
    '=======================================================',
    '  KafkaChat Messaging Gateway',
    '  Port          : ' + PORT,
    '  Kafka topic   : ' + TOPIC,
    '  Partitions    : ' + NUM_PARTITIONS + '  (murmur2 hashing)',
    '  Brokers       : 3 (simulated)',
    '  Consumer poll : ' + POLL_MS + 'ms',
    '  Serialization : HTTP/2-style 4-byte length-prefix frames',
    '-------------------------------------------------------',
    '  Open in browser: http://localhost:' + PORT + '/',
    '=======================================================',
    '',
  ];
  console.log(lines.join('\n'));
});
