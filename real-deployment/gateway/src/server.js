'use strict';

/**
 * server.js — KafkaChat Real Gateway
 * ────────────────────────────────────────────────────────────
 * Identical WebSocket API to the demo server so the same
 * frontend/index.html works without any changes.
 *
 * Real infrastructure path per message:
 *
 *   Client A  ──WS──►  Gateway (Node.js)
 *                         │
 *                         ├─► Redis HGET user:partition:{recipientId}
 *                         │     └─ returns partitionId (O(1), ~0.3ms RTT)
 *                         │
 *                         └─► KafkaJS producer.send()
 *                               key = recipientId
 *                               DefaultPartitioner → murmur2(key) % 16
 *                               topic: chat.messages
 *                               partition: N
 *                                   │
 *                              [Kafka broker persists to log]
 *                                   │
 *                          KafkaJS consumer.run()  ← eachMessage callback
 *                                   │
 *                         Gateway delivers via WebSocket to Client B
 */

const http   = require('http');
const crypto = require('crypto');
const path   = require('path');
const fs     = require('fs');

const config      = require('./config');
const KafkaClient = require('./kafka-client');
const RedisStore  = require('./redis-store');
const { WSServer } = require('./websocket-server');

// ── Infrastructure ────────────────────────────────────────────
const kafkaClient = new KafkaClient();
const redisStore  = new RedisStore();

// ── Runtime state ─────────────────────────────────────────────
// userId → WSSocket  (in-memory; rebuilt on reconnect)
const connections  = new Map();
// userId → { userId, username, partitionId, registeredAt }
const userProfiles = new Map();
// last 200 message traces for the /api/stats endpoint
const traceLog = [];

function addTrace(t) {
  traceLog.unshift(t);
  if (traceLog.length > 200) traceLog.pop();
}

// ── Helpers ───────────────────────────────────────────────────
const sendToClient = (ws, obj) => {
  try { ws.send(JSON.stringify(obj)); } catch (_) {}
};

const broadcast = obj => {
  const m = JSON.stringify(obj);
  for (const ws of connections.values()) {
    try { ws.send(m); } catch (_) {}
  }
};

// Deterministic userId from username (same as demo server)
const makeUserId = username =>
  'u_' + crypto.createHash('md5').update(username.toLowerCase()).digest('hex').slice(0, 8);

// ── Kafka Consumer callback ───────────────────────────────────
async function onKafkaMessage({ partition, offset, payload }) {
  /*
   * payload is the object we serialised in produce():
   * { messageId, fromUserId, fromUsername, recipientId, content,
   *   timestamp, _producedAt, _gatewayInAt, _redisLookupUs }
   */
  const msg = payload;
  if (!msg || !msg.recipientId) return;

  const e2eMs      = Date.now() - msg._producedAt;
  const recipientWs = connections.get(msg.recipientId);

  addTrace({
    messageId: msg.messageId,
    stage: 'consumed',
    partitionId: partition,
    offset,
    e2eLatencyMs: e2eMs,
    timestamp: Date.now(),
  });

  // Deliver to recipient
  if (recipientWs) {
    sendToClient(recipientWs, {
      type:         'message',
      messageId:    msg.messageId,
      fromUserId:   msg.fromUserId,
      fromUsername: msg.fromUsername,
      toUserId:     msg.recipientId,
      content:      msg.content,
      timestamp:    msg.timestamp,
      deliveredAt:  Date.now(),
      _meta: {
        partitionId:     partition,
        offset,
        e2eLatencyMs:    e2eMs,
        produceLatencyUs: msg._produceLatencyUs || 0,
      },
    });
  }

  // Delivery ack back to sender
  const senderWs = connections.get(msg.fromUserId);
  if (senderWs) {
    sendToClient(senderWs, {
      type:          'delivery_ack',
      messageId:     msg.messageId,
      status:        recipientWs ? 'delivered' : 'queued',
      partitionId:   partition,
      offset,
      e2eLatencyMs:  e2eMs,
    });
  }

  // Broadcast architecture trace to all connected clients (powers the diagram)
  broadcast({
    type:        'arch_trace',
    messageId:   msg.messageId,
    fromUserId:  msg.fromUserId,
    toUserId:    msg.recipientId,
    partitionId: partition,
    offset,
    e2eLatencyMs: e2eMs,
    stages: {
      produced:      msg._producedAt,
      gatewayIn:     msg._gatewayInAt,
      redisLookupUs: msg._redisLookupUs,
      consumed:      Date.now(),
    },
  });
}

// ── Stats broadcast (1 second interval) ──────────────────────
function startStatsBroadcast() {
  setInterval(async () => {
    try {
      const kafkaStats = await kafkaClient.getStats();
      const onlineCount = (await redisStore.getOnlineUsers()).length;
      broadcast({
        type: 'stats',
        kafka: kafkaStats,
        redis: {
          avgLookupLatencyUs: redisStore.avgLookupLatencyUs(),
          onlineUsers: onlineCount,
        },
        connections: connections.size,
        timestamp: Date.now(),
      });
    } catch (_) {}
  }, 1000);
}

// ── HTTP request handler ──────────────────────────────────────
function handleHttp(req, res) {
  const url = new URL(req.url, `http://localhost:${config.port}`);

  res.setHeader('Access-Control-Allow-Origin',  '*');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');

  if (req.method === 'OPTIONS') { res.writeHead(204); res.end(); return; }

  // ── Serve frontend HTML ─────────────────────────────────────
  if (req.method === 'GET' && (url.pathname === '/' || url.pathname === '/index.html')) {
    // Try real-deployment/frontend first, fall back to ../frontend
    const candidates = [
      path.join(__dirname, '..', 'frontend', 'index.html'),          // Docker: /app/frontend/
      path.join(__dirname, '..', '..', '..', 'frontend', 'index.html'), // local dev: ../../frontend/
    ];
    const fp = candidates.find(p => { try { fs.accessSync(p); return true; } catch { return false; } });
    if (!fp) { res.writeHead(404); res.end('Frontend not found'); return; }
    fs.readFile(fp, (err, data) => {
      if (err) { res.writeHead(500); res.end('Error reading frontend'); return; }
      res.writeHead(200, { 'Content-Type': 'text/html' });
      res.end(data);
    });
    return;
  }

  res.setHeader('Content-Type', 'application/json');

  // ── POST /api/register ──────────────────────────────────────
  if (req.method === 'POST' && url.pathname === '/api/register') {
    let body = '';
    req.on('data', d => body += d);
    req.on('end', async () => {
      try {
        const { username } = JSON.parse(body);
        if (!username) { res.writeHead(400); res.end(JSON.stringify({ error: 'username required' })); return; }

        const userId      = makeUserId(username);
        const kafkaStats  = await kafkaClient.getStats();
        // Compute partition using the same murmur2 logic KafkaJS uses
        // We replicate it here so we can tell the client which partition
        // their messages will land in before they connect via WS.
        const partitionId = murmur2Partition(userId, kafkaStats.numPartitions);

        if (!userProfiles.has(userId)) {
          userProfiles.set(userId, { userId, username, registeredAt: Date.now(), partitionId });
        }

        // Pre-register partition in Redis so first-message lookup is instant
        await redisStore.registerUser(userId, partitionId, 'pre-register', username);

        res.writeHead(200);
        res.end(JSON.stringify({ userId, username, partitionId }));
      } catch (e) {
        console.error('[HTTP] /api/register error:', e.message);
        res.writeHead(500);
        res.end(JSON.stringify({ error: 'internal error' }));
      }
    });
    return;
  }

  // ── GET /api/users ──────────────────────────────────────────
  if (req.method === 'GET' && url.pathname === '/api/users') {
    (async () => {
      try {
        // Merge in-memory profiles with Redis presence
        const onlineSet = new Set(await redisStore.getOnlineUsers());
        const users = [...userProfiles.values()].map(u => ({
          ...u,
          online: onlineSet.has(u.userId),
        }));
        res.writeHead(200);
        res.end(JSON.stringify(users));
      } catch (e) {
        res.writeHead(500); res.end(JSON.stringify({ error: e.message }));
      }
    })();
    return;
  }

  // ── GET /api/stats ──────────────────────────────────────────
  if (req.method === 'GET' && url.pathname === '/api/stats') {
    (async () => {
      try {
        const kafkaStats = await kafkaClient.getStats();
        const onlineUsers = await redisStore.getOnlineUsers();
        res.writeHead(200);
        res.end(JSON.stringify({
          kafka: kafkaStats,
          redis: {
            avgLookupLatencyUs: redisStore.avgLookupLatencyUs(),
            onlineUsers: onlineUsers.length,
          },
          connections: connections.size,
          recentTraces: traceLog.slice(0, 20),
        }));
      } catch (e) {
        res.writeHead(500); res.end(JSON.stringify({ error: e.message }));
      }
    })();
    return;
  }

  // ── GET /api/partitions ─────────────────────────────────────
  if (req.method === 'GET' && url.pathname === '/api/partitions') {
    (async () => {
      try {
        const stats  = await kafkaClient.getStats();
        const users  = [...userProfiles.values()];
        const partitions = Array.from({ length: config.kafka.numPartitions }, (_, i) => ({
          id:    i,
          users: users.filter(u => u.partitionId === i).map(u => u.username),
          ...((stats.partitions || []).find(p => p.id === i) || {}),
        }));
        res.writeHead(200);
        res.end(JSON.stringify(partitions));
      } catch (e) {
        res.writeHead(500); res.end(JSON.stringify({ error: e.message }));
      }
    })();
    return;
  }

  res.writeHead(404);
  res.end(JSON.stringify({ error: 'not found' }));
}

// ── WebSocket message handler ─────────────────────────────────
function handleWsMessage(ws, rawMsg) {
  let msg;
  try { msg = JSON.parse(rawMsg); } catch (_) { return; }

  switch (msg.type) {

    case 'auth': {
      const { userId, username } = msg;
      if (!userId || !username) return;

      const partitionId = murmur2Partition(userId, config.kafka.numPartitions);

      if (!userProfiles.has(userId)) {
        userProfiles.set(userId, { userId, username, registeredAt: Date.now(), partitionId });
      }

      // Register in Redis (async, fire-and-forget for low latency)
      redisStore.registerUser(userId, partitionId, ws.id, username).catch(console.error);

      connections.set(userId, ws);
      ws.userId   = userId;
      ws.username = username;

      const onlineUsers = [...userProfiles.values()].map(u => ({
        ...u,
        online: connections.has(u.userId),
      }));

      sendToClient(ws, {
        type:       'auth_ok',
        userId,
        username,
        partitionId,
        sessionId:  ws.id,
        onlineUsers,
      });

      broadcast({ type: 'user_online', userId, username, partitionId });
      console.log(`[WS] ${username} online -> P${partitionId}  session=${ws.id.slice(0, 8)}`);
      break;
    }

    case 'send_message': {
      const { recipientId, content } = msg;
      if (!ws.userId || !recipientId || !content) return;

      const gatewayInAt = Date.now();
      const messageId   = crypto.randomUUID();

      // Async: Redis lookup → Kafka produce → send_ack
      (async () => {
        try {
          // 1. Redis lookup — get pre-registered partition for recipient
          const t0Redis = process.hrtime.bigint();
          let partitionHint = await redisStore.getPartitionForUser(recipientId);
          const redisLookupUs = Number(process.hrtime.bigint() - t0Redis) / 1000;

          // Fallback: compute partition locally if Redis misses
          if (partitionHint === null) {
            partitionHint = murmur2Partition(recipientId, config.kafka.numPartitions);
          }

          // 2. Kafka produce — key = recipientId → murmur2 partition assignment
          const t0Kafka = process.hrtime.bigint();
          const { latencyUs: produceLatencyUs } = await kafkaClient.produce(
            recipientId,   // key → DefaultPartitioner → murmur2(key) % 16
            {
              messageId,
              fromUserId:   ws.userId,
              fromUsername: ws.username,
              recipientId,
              content,
              timestamp:    Date.now(),
              _producedAt:  Date.now(),
              _gatewayInAt: gatewayInAt,
              _redisLookupUs: redisLookupUs,
              _produceLatencyUs: 0,   // filled after the fact
            }
          );
          const kafkaWriteUs = Number(process.hrtime.bigint() - t0Kafka) / 1000;

          addTrace({
            messageId,
            stage:       'produced',
            fromUserId:  ws.userId,
            recipientId,
            partitionId: partitionHint,
            redisLookupUs,
            kafkaWriteUs,
            produceLatencyUs,
            timestamp:   Date.now(),
          });

          // 3. Immediate ack to sender with timing breakdown
          sendToClient(ws, {
            type:            'send_ack',
            messageId,
            partitionId:     partitionHint,
            redisLookupUs:   redisLookupUs.toFixed(2),
            kafkaWriteUs:    kafkaWriteUs.toFixed(2),
            produceLatencyUs: produceLatencyUs.toFixed(2),
            timestamp:       Date.now(),
          });

        } catch (err) {
          console.error('[WS] send_message error:', err.message);
          sendToClient(ws, { type: 'error', messageId, error: err.message });
        }
      })();
      break;
    }

    case 'get_users': {
      const users = [...userProfiles.values()].map(u => ({
        ...u,
        online: connections.has(u.userId),
      }));
      sendToClient(ws, { type: 'users_list', users });
      break;
    }

    case 'ping': {
      sendToClient(ws, { type: 'pong', ts: Date.now() });
      break;
    }
  }
}

// ── murmur2 partition assignment ──────────────────────────────
// Replicates KafkaJS DefaultPartitioner's algorithm so /api/register
// can tell the client their partition before the WS handshake.
function murmur2Partition(key, numPartitions) {
  const data = Buffer.from(key, 'utf8');
  const seed = 0x9747b28c;
  const m    = 0x5bd1e995;
  const r    = 24;
  let h = (seed ^ data.length) >>> 0;
  let i = 0;
  while (i + 4 <= data.length) {
    let k = (data[i] | (data[i+1] << 8) | (data[i+2] << 16) | (data[i+3] << 24)) >>> 0;
    k = Math.imul(k, m) >>> 0;
    k ^= k >>> r;
    k = Math.imul(k, m) >>> 0;
    h = Math.imul(h, m) >>> 0;
    h ^= k;
    i += 4;
  }
  const rem = data.length - i;
  if (rem >= 3) h ^= data[i+2] << 16;
  if (rem >= 2) h ^= data[i+1] << 8;
  if (rem >= 1) { h ^= data[i]; h = Math.imul(h, m) >>> 0; }
  h ^= h >>> 13;
  h = Math.imul(h, m) >>> 0;
  h ^= h >>> 15;
  return (h >>> 0) % numPartitions;
}

// ── Boot sequence ─────────────────────────────────────────────
async function start() {
  console.log('[Boot] Connecting to Kafka and Redis...');

  // Connect Kafka producer + admin
  await kafkaClient.connect();

  // Start Kafka consumer (will call onKafkaMessage for every record)
  await kafkaClient.startConsumer(onKafkaMessage);

  // HTTP + WebSocket server
  const server = http.createServer(handleHttp);
  const wss    = new WSServer(server);

  wss.on('connection', (ws, req) => {
    ws.on('message', raw => handleWsMessage(ws, raw));
    ws.on('close', () => {
      if (ws.userId) {
        redisStore.unregisterUser(ws.userId).catch(console.error);
        connections.delete(ws.userId);
        broadcast({ type: 'user_offline', userId: ws.userId, username: ws.username });
        console.log(`[WS] ${ws.username} offline`);
      }
    });
    ws.on('error', err => console.error('[WS] Socket error:', err.message));
  });

  server.listen(config.port, '0.0.0.0', () => {
    const lines = [
      '',
      '=======================================================',
      '  KafkaChat — Real Deployment Gateway',
      '  Port            : ' + config.port,
      '  Kafka brokers   : ' + config.kafka.brokers.join(', '),
      '  Kafka topic     : ' + config.kafka.topic,
      '  Partitions      : ' + config.kafka.numPartitions,
      '  Consumer group  : ' + config.kafka.consumerGroupId,
      '  Redis           : ' + config.redis.url.replace(/:([^@]+)@/, ':***@'),
      '-------------------------------------------------------',
      '  Frontend        : http://localhost:' + config.port + '/',
      '  Stats API       : http://localhost:' + config.port + '/api/stats',
      '=======================================================',
      '',
    ];
    console.log(lines.join('\n'));
  });

  startStatsBroadcast();

  // ── Graceful shutdown ──────────────────────────────────────
  const shutdown = async signal => {
    console.log(`\n[Boot] Received ${signal} — shutting down gracefully...`);
    server.close();
    await kafkaClient.disconnect();
    await redisStore.quit();
    process.exit(0);
  };
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT',  () => shutdown('SIGINT'));
}

start().catch(err => {
  console.error('[Boot] Fatal startup error:', err);
  process.exit(1);
});
