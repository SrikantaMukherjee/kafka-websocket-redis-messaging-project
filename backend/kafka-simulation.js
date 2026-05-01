/**
 * kafka-simulation.js
 *
 * In-process simulation of:
 *   - Kafka cluster with N partitions
 *   - Murmur2 partition assignment by user_id hash
 *   - Topic/partition/offset tracking
 *   - Consumer group with offset commits
 *   - RedisStore: user→partition mapping + presence tracking
 *
 * Designed to faithfully represent real Kafka semantics
 * while running entirely in-process for demo purposes.
 */

'use strict';

const { EventEmitter } = require('events');
const crypto = require('crypto');

// ─────────────────────────────────────────────
//  Murmur2 hash  (same algorithm Kafka uses for
//  default partition assignment)
// ─────────────────────────────────────────────
function murmur2(data) {
  const seed = 0x9747b28c;
  const m = 0x5bd1e995;
  const r = 24;
  let h = seed ^ data.length;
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
  return h >>> 0;
}

function partitionForUserId(userId, numPartitions) {
  const buf = Buffer.from(userId, 'utf8');
  const hash = murmur2(buf);
  return hash % numPartitions;
}

// ─────────────────────────────────────────────
//  Kafka Partition
// ─────────────────────────────────────────────
class KafkaPartition {
  constructor(partitionId) {
    this.id = partitionId;
    this.log = [];          // append-only message log
    this.committedOffsets = {}; // consumerGroupId → offset
  }

  append(message) {
    const offset = this.log.length;
    const record = {
      offset,
      timestamp: Date.now(),
      key: message.key,
      value: message.value,
      headers: message.headers || {},
    };
    this.log.push(record);
    return offset;
  }

  read(fromOffset, maxRecords = 100) {
    return this.log.slice(fromOffset, fromOffset + maxRecords);
  }

  commitOffset(groupId, offset) {
    this.committedOffsets[groupId] = offset;
  }

  getCommittedOffset(groupId) {
    return this.committedOffsets[groupId] ?? 0;
  }

  get highWatermark() {
    return this.log.length;
  }

  get lag() {
    // For a simple view: messages produced - messages consumed
    return Object.values(this.committedOffsets).reduce((acc, off) => {
      return acc + Math.max(0, this.log.length - off);
    }, 0);
  }
}

// ─────────────────────────────────────────────
//  Kafka Topic
// ─────────────────────────────────────────────
class KafkaTopic {
  constructor(name, numPartitions) {
    this.name = name;
    this.numPartitions = numPartitions;
    this.partitions = Array.from({ length: numPartitions }, (_, i) => new KafkaPartition(i));
  }

  getPartition(partitionId) {
    return this.partitions[partitionId];
  }

  getPartitionForKey(key) {
    const partitionId = partitionForUserId(key, this.numPartitions);
    return { partitionId, partition: this.partitions[partitionId] };
  }

  stats() {
    return this.partitions.map(p => ({
      id: p.id,
      messages: p.highWatermark,
      lag: p.lag,
    }));
  }
}

// ─────────────────────────────────────────────
//  Kafka Cluster
// ─────────────────────────────────────────────
class KafkaCluster extends EventEmitter {
  constructor({ numPartitions = 16, brokers = 3 } = {}) {
    super();
    this.numPartitions = numPartitions;
    this.brokers = brokers;
    this.topics = {};
    this.metrics = {
      totalProduced: 0,
      totalConsumed: 0,
      produceLatencies: [],   // rolling window
      throughputSamples: [],  // [{ ts, count }]
    };
  }

  createTopic(name, numPartitions) {
    const parts = numPartitions || this.numPartitions;
    this.topics[name] = new KafkaTopic(name, parts);
    return this.topics[name];
  }

  getTopic(name) {
    if (!this.topics[name]) this.createTopic(name);
    return this.topics[name];
  }

  /**
   * Produce a message to a topic.
   * Returns: { partitionId, offset, produceLatencyMs }
   */
  produce(topicName, key, value, headers = {}) {
    const t0 = process.hrtime.bigint();
    const topic = this.getTopic(topicName);
    const { partitionId, partition } = topic.getPartitionForKey(key);

    const serialized = this._serialize({ key, value, headers });
    const offset = partition.append({
      key,
      value: serialized,
      headers,
    });

    const latencyNs = Number(process.hrtime.bigint() - t0);
    const latencyUs = latencyNs / 1000;

    this.metrics.totalProduced++;
    this.metrics.produceLatencies.push(latencyUs);
    if (this.metrics.produceLatencies.length > 1000) {
      this.metrics.produceLatencies.shift();
    }

    // Track throughput
    const now = Date.now();
    this.metrics.throughputSamples.push({ ts: now, count: 1 });
    // Keep 10s window
    const cutoff = now - 10000;
    this.metrics.throughputSamples = this.metrics.throughputSamples.filter(s => s.ts >= cutoff);

    this.emit('message', { topicName, partitionId, offset, key, value, headers });
    return { partitionId, offset, produceLatencyUs: latencyUs };
  }

  /**
   * Consume messages for a consumer group from a topic+partition.
   */
  consume(topicName, partitionId, consumerGroupId) {
    const topic = this.getTopic(topicName);
    const partition = topic.getPartition(partitionId);
    const fromOffset = partition.getCommittedOffset(consumerGroupId);
    const records = partition.read(fromOffset);

    if (records.length > 0) {
      const newOffset = fromOffset + records.length;
      partition.commitOffset(consumerGroupId, newOffset);
      this.metrics.totalConsumed += records.length;
      return records.map(r => ({ ...r, value: this._deserialize(r.value) }));
    }
    return [];
  }

  _serialize(data) {
    // Simulate binary serialization (msgpack-style via JSON + length prefix)
    const json = JSON.stringify(data);
    return Buffer.from(json, 'utf8');
  }

  _deserialize(buf) {
    try {
      return JSON.parse(buf.toString('utf8'));
    } catch {
      return buf;
    }
  }

  currentThroughput() {
    const now = Date.now();
    const windowMs = 1000;
    const recent = this.metrics.throughputSamples.filter(s => s.ts >= now - windowMs);
    return recent.reduce((a, s) => a + s.count, 0);
  }

  avgProduceLatencyUs() {
    const lats = this.metrics.produceLatencies;
    if (!lats.length) return 0;
    return lats.reduce((a, b) => a + b, 0) / lats.length;
  }

  getStats() {
    const topicStats = {};
    for (const [name, topic] of Object.entries(this.topics)) {
      topicStats[name] = topic.stats();
    }
    return {
      brokers: this.brokers,
      numPartitions: this.numPartitions,
      totalProduced: this.metrics.totalProduced,
      totalConsumed: this.metrics.totalConsumed,
      throughputMsgSec: this.currentThroughput(),
      avgProduceLatencyUs: this.avgProduceLatencyUs().toFixed(1),
      topics: topicStats,
    };
  }
}

// ─────────────────────────────────────────────
//  Redis Store (in-memory simulation)
//  Tracks: user presence, user→partition mapping,
//          user→websocket session mapping
// ─────────────────────────────────────────────
class RedisStore {
  constructor() {
    this._store = {};       // generic key-value
    this._hashes = {};      // hash maps (HSET/HGET)
    this._sets = {};        // sets (SADD/SMEMBERS)
    this._ttls = {};        // TTL tracking
    this._lookupLatencies = [];
  }

  // ── Key-Value ──
  set(key, value, ttlMs = null) {
    this._store[key] = value;
    if (ttlMs) {
      clearTimeout(this._ttls[key]);
      this._ttls[key] = setTimeout(() => delete this._store[key], ttlMs);
    }
    return 'OK';
  }

  get(key) {
    const t0 = process.hrtime.bigint();
    const val = this._store[key] ?? null;
    const latencyUs = Number(process.hrtime.bigint() - t0) / 1000;
    this._lookupLatencies.push(latencyUs);
    if (this._lookupLatencies.length > 1000) this._lookupLatencies.shift();
    return val;
  }

  del(key) {
    const existed = key in this._store;
    delete this._store[key];
    clearTimeout(this._ttls[key]);
    return existed ? 1 : 0;
  }

  // ── Hash Maps ──
  hset(hash, field, value) {
    if (!this._hashes[hash]) this._hashes[hash] = {};
    this._hashes[hash][field] = value;
    return 1;
  }

  hget(hash, field) {
    return this._hashes[hash]?.[field] ?? null;
  }

  hgetall(hash) {
    return this._hashes[hash] ? { ...this._hashes[hash] } : null;
  }

  hdel(hash, field) {
    if (this._hashes[hash]) {
      delete this._hashes[hash][field];
      return 1;
    }
    return 0;
  }

  // ── Sets ──
  sadd(key, ...members) {
    if (!this._sets[key]) this._sets[key] = new Set();
    members.forEach(m => this._sets[key].add(m));
    return members.length;
  }

  srem(key, member) {
    return this._sets[key]?.delete(member) ? 1 : 0;
  }

  smembers(key) {
    return this._sets[key] ? [...this._sets[key]] : [];
  }

  sismember(key, member) {
    return this._sets[key]?.has(member) ? 1 : 0;
  }

  avgLookupLatencyUs() {
    const lats = this._lookupLatencies;
    if (!lats.length) return 0;
    return (lats.reduce((a, b) => a + b, 0) / lats.length).toFixed(2);
  }

  // ── User Presence / Partition Registry ──
  registerUser(userId, partitionId, sessionId) {
    this.hset('user:partitions', userId, partitionId);
    this.hset('user:sessions', userId, sessionId);
    this.sadd('online:users', userId);
  }

  unregisterUser(userId) {
    this.hdel('user:partitions', userId);
    this.hdel('user:sessions', userId);
    this.srem('online:users', userId);
  }

  getPartitionForUser(userId) {
    return this.hget('user:partitions', userId);
  }

  getSessionForUser(userId) {
    return this.hget('user:sessions', userId);
  }

  getOnlineUsers() {
    return this.smembers('online:users');
  }

  isOnline(userId) {
    return this.sismember('online:users', userId) === 1;
  }
}

module.exports = { KafkaCluster, RedisStore, partitionForUserId, murmur2 };
