'use strict';

/**
 * redis-store.js
 *
 * Wraps ioredis with the same interface used by the demo's
 * in-memory RedisStore — so gateway logic is identical.
 *
 * Key schema:
 *   user:partition:{userId}   → partitionId  (string)
 *   user:session:{userId}     → sessionId    (string)
 *   user:username:{userId}    → username     (string)
 *   online:users              → Redis Set of userId strings
 *   user:profile:{userId}     → Hash { username, partitionId, registeredAt }
 */

const Redis = require('ioredis');
const config = require('./config');

class RedisStore {
  constructor() {
    this._client = new Redis(config.redis.url, config.redis.options);
    this._latencies = [];

    this._client.on('connect',   () => console.log('[Redis] Connected'));
    this._client.on('ready',     () => console.log('[Redis] Ready'));
    this._client.on('error',     err => console.error('[Redis] Error:', err.message));
    this._client.on('reconnecting', () => console.log('[Redis] Reconnecting...'));
  }

  get client() { return this._client; }

  // ── User registration ───────────────────────────────────────
  async registerUser(userId, partitionId, sessionId, username) {
    const ttl = config.redis.presenceTTLSeconds;
    const pipeline = this._client.pipeline();

    pipeline.set(`user:partition:${userId}`, String(partitionId), 'EX', ttl * 10);
    pipeline.set(`user:session:${userId}`,   sessionId,           'EX', ttl);
    pipeline.set(`user:username:${userId}`,  username,            'EX', ttl * 10);
    pipeline.sadd('online:users', userId);
    pipeline.hset(`user:profile:${userId}`,
      'username',    username,
      'partitionId', String(partitionId),
      'registeredAt', Date.now()
    );
    pipeline.expire(`user:profile:${userId}`, ttl * 10);

    await pipeline.exec();
  }

  async unregisterUser(userId) {
    await this._client.pipeline()
      .del(`user:session:${userId}`)
      .srem('online:users', userId)
      .exec();
    // Keep partition + profile so reconnects are fast
  }

  async getPartitionForUser(userId) {
    const t0 = process.hrtime.bigint();
    const val = await this._client.get(`user:partition:${userId}`);
    const us = Number(process.hrtime.bigint() - t0) / 1000;
    this._trackLatency(us);
    return val !== null ? parseInt(val, 10) : null;
  }

  async getSessionForUser(userId) {
    return this._client.get(`user:session:${userId}`);
  }

  async getOnlineUsers() {
    return this._client.smembers('online:users');
  }

  async isOnline(userId) {
    const res = await this._client.sismember('online:users', userId);
    return res === 1;
  }

  async getUserProfile(userId) {
    return this._client.hgetall(`user:profile:${userId}`);
  }

  async getAllProfiles() {
    // Scan for all profile keys
    const keys = await this._scanKeys('user:profile:*');
    if (!keys.length) return [];
    const pipeline = this._client.pipeline();
    keys.forEach(k => pipeline.hgetall(k));
    const results = await pipeline.exec();
    return results
      .map(([err, val]) => (err || !val) ? null : val)
      .filter(Boolean)
      .map(p => ({ ...p, partitionId: parseInt(p.partitionId, 10) || 0 }));
  }

  // ── Metrics ─────────────────────────────────────────────────
  _trackLatency(us) {
    this._latencies.push(us);
    if (this._latencies.length > 1000) this._latencies.shift();
  }

  avgLookupLatencyUs() {
    if (!this._latencies.length) return 0;
    const sum = this._latencies.reduce((a, b) => a + b, 0);
    return (sum / this._latencies.length).toFixed(2);
  }

  // ── Helpers ─────────────────────────────────────────────────
  async _scanKeys(pattern) {
    const keys = [];
    let cursor = '0';
    do {
      const [next, batch] = await this._client.scan(cursor, 'MATCH', pattern, 'COUNT', 100);
      cursor = next;
      keys.push(...batch);
    } while (cursor !== '0');
    return keys;
  }

  async quit() {
    await this._client.quit();
  }
}

module.exports = RedisStore;
