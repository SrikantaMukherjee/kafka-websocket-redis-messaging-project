/**
 * gateway.js
 *
 * Messaging Gateway Server
 * ────────────────────────
 * Architecture:
 *
 *   Client (WebSocket)
 *     │
 *     ▼
 *   Gateway (Node.js HTTP server + WS upgrade)
 *     │  ┌─ REST /api/register, /api/users, /api/stats
 *     │  └─ WebSocket /ws
 *     │
 *     ├─► Redis (in-memory) ── user→partition lookup
 *     │
 *     └─► Kafka Cluster (simulated, 16 partitions)
 *           │  partition = murmur2(recipient_id) % 16
 *           │
 *           └─► Consumer (polls partitions, delivers to WebSocket)
 *
 * HTTP/2 framing is simulated: messages are binary-serialized
 * with a 4-byte length-prefix header (similar to HTTP/2 DATA frames).
 */

'use strict';

const http  = require('http');
const crypto = require('crypto');
const { KafkaCluster, RedisStore, partitionForUserId } = require('./kafka-simulation');
const { WSServer } = require('./websocket-server');

// ── Configuration ──────────────────────────────────────────────────────────
const PORT            = 3001;
const TOPIC           = 'chat.messages';
const NUM_PARTITIONS  = 16;
const CONSUMER_GROUP  = 'chat-consumers';
const POLL_INTERVAL_MS = 20;   // Consumer poll every 20ms (50 polls/sec)

// ── Infrastructure ─────────────────────────────────────────────────────────
const kafka = new KafkaCluster({ numPartitions: NUM_PARTITIONS, brokers: 3 });
const redis = new RedisStore();
kafka.createTopic(TOPIC, NUM_PARTITIONS);

// ── Connection Registry ────────────────────────────────────────────────────
// userId → WSSocket
const connections = new Map();

// ── User Registry (persisted across reconnects) ───────────────────────────
const userProfiles = new Map(); // userId → { username, userId, registeredAt }

// ── Message trace log (last 200 messages for frontend telemetry) ──────────
const traceLog = [];
function addTrace(trace) {
  traceLog.unshift(trace);
  if (traceLog.length > 200) traceLog.pop();
}

// ── HTTP/2-style binary serialization ─────────────────────────────────────
// Frame: [4-byte length][payload JSON]
function h2Serialize(obj) {
  const json = JSON.stringify(obj);
  const payload = Buffer.from(json, 'utf8');
  const frame = Buffer.alloc(4 + payload.length);
  frame.writeUInt32BE(payload.length, 0);
  payload.copy(frame, 4);
  return frame;
}

function h2Deserialize(buf) {
  const len = buf.readUInt32BE(0);
  const payload = buf.slice(4, 4 + len);
  return JSON.parse(payload.toString('utf8'));
}

// ── Broadcast to a WebSocket ───────────────────────────────────────────────
function sendToClient(ws, obj) {
  try {
    ws.send(JSON.stringify(obj));
  } catch (e) {
    // ignore
  }
}

// ── Broadcast to all connections ──────────────────────────────────────────
function broadcast(obj) {
  const msg = JSON.stringify(obj);
  for (const ws of connections.values()) {
    try { ws.send(msg); } catch (_) {}
  }
}

// ── Kafka Consumer Loop ────────────────────────────────────────────────────
// Each partition is polled. When records arrive, we deliver to recipient.
function startConsumer() {
  setInterval(() => {
    const topic = kafka.getTopic(TOPIC);
    for (let partId = 0; partId < NUM_PARTITIONS; partId++) {
      const records = kafka.consume(TOPIC, partId, CONSUMER_GROUP);
      for (const record of records) {
        const t0 = Date.now();
        // record.value is the deserialized frame: { key, value, headers }
        // The actual message payload is nested at .value.value
        const frame = record.value;
        const msg = (frame && typeof frame === 'object' && frame.value) ? frame.value : frame;
        if (!msg || !msg.recipientId) continue;

        const recipientWs = connections.get(msg.recipientId);
        const consumeLatencyMs = Date.now() - msg._producedAt;

        // Update trace
        const trace = {
          messageId: msg.messageId,
          stage: 'consumed',
          partitionId: partId,
          offset: record.offset,
          consumeLatencyMs,
          timestamp: Date.now(),
        };
        addTrace(trace);

        // Deliver to recipient's WebSocket if online
        if (recipientWs) {
          sendToClient(recipientWs, {
            type: 'message',
            messageId: msg.messageId,
            fromUserId: msg.fromUserId,
            fromUsername: msg.fromUsername,
            toUserId: msg.recipientId,
            content: msg.content,
            timestamp: msg.timestamp,
            deliveredAt: Date.now(),
            _meta: {
              partitionId: partId,
              offset: record.offset,
              e2eLatencyMs: consumeLatencyMs,
              produceLatencyUs: msg._produceLatencyUs,
            },
          });
        }

        // Also send delivery confirmation to sender
        const senderWs = connections.get(msg.fromUserId);
        if (senderWs) {
          sendToClient(senderWs, {
            type: 'delivery_ack',
            messageId: msg.messageId,
            status: recipientWs ? 'delivered' : 'queued',
            partitionId: partId,
            offset: record.offset,
            e2eLatencyMs: consumeLatencyMs,
          });
        }

        // Broadcast architecture trace to all clients
        broadcast({
          type: 'arch_trace',
          messageId: msg.messageId,
          fromUserId: msg.fromUserId,
          toUserId: msg.recipientId,
          partitionId: partId,
          offset: record.offset,
          stages: {
            produced:  msg._producedAt,
            gatewayIn: msg._gatewayInAt,
            redisLookupUs: msg._redisLookupUs,
            kafkaWriteUs: msg._kafkaWriteUs,
            consumed: Date.now(),
          },
          e2eLatencyMs: consumeLatencyMs,
        });
      }
    }
  }, POLL_INTERVAL_MS);
}

// ── Stats broadcaster ──────────────────────────────────────────────────────
function startStatsBroadcast() {
  setInterval(() => {
    const stats = kafka.getStats();
    broadcast({
      type: 'stats',
      kafka: stats,
      redis: {
        avgLookupLatencyUs: redis.avgLookupLatencyUs(),
        onlineUsers: redis.getOnlineUsers().length,
      },
      connections: connections.size,
      timestamp: Date.now(),
    });
  }, 1000);
}

// ── HTTP Router ────────────────────────────────────────────────────────────
function handleHttp(req, res) {
  const url = new URL(req.url, `http://localhost:${PORT}`);
  const path = url.pathname;

  // CORS
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  // POST /api/register
  if (req.method === 'POST' && path === '/api/register') {
    let body = '';
    req.on('data', d => (body += d));
    req.on('end', () => {
      try {
        const { username } = JSON.parse(body);
        if (!username) { res.writeHead(400); res.end(JSON.stringify({ error: 'username required' })); return; }
        const userId = 'u_' + crypto.createHash('md5').update(username.toLowerCase()).digest('hex').slice(0, 8);
        const partitionId = partitionForUserId(userId, NUM_PARTITIONS);
        if (!userProfiles.has(userId)) {
          userProfiles.set(userId, { userId, username, registeredAt: Date.now(), partitionId });
        }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ userId, username, partitionId }));
      } catch (e) {
        res.writeHead(400); res.end(JSON.stringify({ error: 'bad request' }));
      }
    });
    return;
  }

  // GET /api/users
  if (req.method === 'GET' && path === '/api/users') {
    const users = [...userProfiles.values()].map(u => ({
      ...u,
      online: redis.isOnline(u.userId),
    }));
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(users));
    return;
  }

  // GET /api/stats
  if (req.method === 'GET' && path === '/api/stats') {
    const stats = kafka.getStats();
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      kafka: stats,
      redis: { avgLookupLatencyUs: redis.avgLookupLatencyUs(), onlineUsers: redis.getOnlineUsers().length },
      connections: connections.size,
      recentTraces: traceLog.slice(0, 20),
    }));
    return;
  }

  // GET /api/partitions
  if (req.method === 'GET' && path === '/api/partitions') {
    const topic = kafka.getTopic(TOPIC);
    const partitions = topic.partitions.map(p => ({
      id: p.id,
      messages: p.highWatermark,
      users: [...userProfiles.values()].filter(u => u.partitionId === p.id).map(u => u.username),
    }));
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(partitions));
    return;
  }

  res.writeHead(404);
  res.end(JSON.stringify({ error: 'not found' }));
}

// ── WebSocket Message Handler ──────────────────────────────────────────────
function handleWsMessage(ws, rawMsg) {
  let msg;
  try {
    msg = JSON.parse(rawMsg);
  } catch {
    return;
  }

  switch (msg.type) {
    case 'auth': {
      // Client authenticates: { type: 'auth', userId, username }
      const { userId, username } = msg;
      if (!userId || !username) return;

      // Ensure user profile exists
      if (!userProfiles.has(userId)) {
        const partitionId = partitionForUserId(userId, NUM_PARTITIONS);
        userProfiles.set(userId, { userId, username, registeredAt: Date.now(), partitionId });
      }

      const partitionId = partitionForUserId(userId, NUM_PARTITIONS);

      // Register in Redis
      redis.registerUser(userId, partitionId, ws.id);

      // Map connection
      connections.set(userId, ws);
      ws.userId = userId;
      ws.username = username;

      sendToClient(ws, {
        type: 'auth_ok',
        userId,
        username,
        partitionId,
        sessionId: ws.id,
        onlineUsers: [...userProfiles.values()].map(u => ({
          ...u,
          online: redis.isOnline(u.userId),
        })),
      });

      // Notify others
      broadcast({
        type: 'user_online',
        userId,
        username,
        partitionId,
      });
      break;
    }

    case 'send_message': {
      // { type: 'send_message', recipientId, content }
      const { recipientId, content } = msg;
      if (!ws.userId || !recipientId || !content) return;

      const gatewayInAt = Date.now();
      const messageId = crypto.randomUUID();

      // 1. Redis lookup: get partition for recipient
      const t0Redis = process.hrtime.bigint();
      const partitionId = redis.getPartitionForUser(recipientId)
        ?? partitionForUserId(recipientId, NUM_PARTITIONS);
      const redisLookupUs = Number(process.hrtime.bigint() - t0Redis) / 1000;

      // 2. Produce to Kafka
      const t0Kafka = process.hrtime.bigint();
      const { offset, produceLatencyUs } = kafka.produce(
        TOPIC,
        recipientId,   // partition key = recipient
        {
          messageId,
          fromUserId: ws.userId,
          fromUsername: ws.username,
          recipientId,
          content,
          timestamp: Date.now(),
          _producedAt: Date.now(),
          _gatewayInAt: gatewayInAt,
          _redisLookupUs: redisLookupUs,
          _kafkaWriteUs: 0, // filled below
          _produceLatencyUs: 0,
        },
      );
      const kafkaWriteUs = Number(process.hrtime.bigint() - t0Kafka) / 1000;

      // Add trace
      addTrace({
        messageId,
        stage: 'produced',
        fromUserId: ws.userId,
        recipientId,
        partitionId,
        offset,
        redisLookupUs,
        kafkaWriteUs,
        produceLatencyUs,
        timestamp: Date.now(),
      });

      // Acknowledge to sender immediately
      sendToClient(ws, {
        type: 'send_ack',
        messageId,
        partitionId,
        offset,
        redisLookupUs: redisLookupUs.toFixed(2),
        kafkaWriteUs: kafkaWriteUs.toFixed(2),
        produceLatencyUs: produceLatencyUs.toFixed(2),
        timestamp: Date.now(),
      });
      break;
    }

    case 'get_users': {
      sendToClient(ws, {
        type: 'users_list',
        users: [...userProfiles.values()].map(u => ({
          ...u,
          online: redis.isOnline(u.userId),
        })),
      });
      break;
    }

    case 'ping': {
      sendToClient(ws, { type: 'pong', ts: Date.now() });
      break;
    }
  }
}

// ── Start Server ──────────────────────────────────────────────────────────
const server = http.createServer(handleHttp);
const wss = new WSServer(server);

wss.on('connection', (ws, req) => {
  console.log(`[WS] New connection ${ws.id}`);

  ws.on('message', raw => handleWsMessage(ws, raw));

  ws.on('close', () => {
    if (ws.userId) {
      redis.unregisterUser(ws.userId);
      connections.delete(ws.userId);
      console.log(`[WS] ${ws.username} (${ws.userId}) disconnected`);
      broadcast({ type: 'user_offline', userId: ws.userId, username: ws.username });
    }
  });

  ws.on('error', err => console.error('[WS] Error:', err.message));
});

startConsumer();
startStatsBroadcast();

server.listen(PORT, () => {
  console.log([
    '',
    '=======================================================',
    '  Messaging Gateway Server',
    `  Port:       ${PORT}`,
    `  Partitions: ${NUM_PARTITIONS}  Topic: ${TOPIC}`,
    '  HTTP/2 serialization: enabled (4-byte frame header)',
    `  Consumer poll interval: ${POLL_INTERVAL_MS}ms`,
    '=======================================================',
    '',
  ].join('\n'));
});

module.exports = { server, kafka, redis };
