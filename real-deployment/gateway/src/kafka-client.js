'use strict';

/**
 * kafka-client.js
 *
 * Wraps KafkaJS with:
 *   - Producer with idempotent delivery + configurable acks
 *   - Consumer group subscribed to all partitions of chat.messages
 *   - murmur2-compatible partition key routing (KafkaJS uses the
 *     same DefaultPartitioner which applies murmur2 on the key)
 *   - Metrics: produce latency, throughput, consumer lag
 *
 * The partitioner used here is KafkaJS's DefaultPartitioner, which
 * implements the same murmur2 algorithm as the Java client and as
 * the demo's in-process simulation — so partition assignments are
 * identical between the demo and real deployment.
 */

const { Kafka, CompressionTypes, logLevel } = require('kafkajs');
const config = require('./config');

class KafkaClient {
  constructor() {
    this._kafka = new Kafka({
      clientId:          config.kafka.clientId,
      brokers:           config.kafka.brokers,
      retry:             config.kafka.retry,
      connectionTimeout: config.kafka.connectionTimeout,
      requestTimeout:    config.kafka.requestTimeout,
      logLevel:          logLevel.WARN,  // reduce noise; change to INFO for debugging
    });

    this._producer = null;
    this._consumer = null;
    this._admin    = null;

    // Metrics
    this._metrics = {
      totalProduced:    0,
      totalConsumed:    0,
      produceLatencies: [],     // rolling 1000-sample window (microseconds)
      throughputWindow: [],     // [{ ts, count }] — 10s rolling window
      consumerLag:      {},     // partitionId -> lag
    };
  }

  // ── Connect ─────────────────────────────────────────────────
  async connect() {
    // Producer
    this._producer = this._kafka.producer({
      idempotent:              true,
      transactionalId:         undefined,
      maxInFlightRequests:     5,
      allowAutoTopicCreation:  false,
    });
    await this._producer.connect();
    console.log('[Kafka] Producer connected');

    // Admin (for stats / lag)
    this._admin = this._kafka.admin();
    await this._admin.connect();
    console.log('[Kafka] Admin connected');
  }

  // ── Start consumer (call once, pass message handler) ────────
  async startConsumer(onMessage) {
    this._consumer = this._kafka.consumer({
      groupId:              config.kafka.consumerGroupId,
      sessionTimeout:       30000,
      heartbeatInterval:    3000,
      maxBytesPerPartition: config.kafka.consumer.maxBytesPerPartition,
      minBytes:             config.kafka.consumer.minBytes,
      maxWaitTimeInMs:      config.kafka.consumer.maxWaitTimeInMs,
      autoCommit:           true,
      autoCommitInterval:   config.kafka.consumer.autoCommitInterval,
    });

    await this._consumer.connect();
    console.log('[Kafka] Consumer connected');

    await this._consumer.subscribe({
      topic:         config.kafka.topic,
      fromBeginning: config.kafka.consumer.fromBeginning,
    });
    console.log('[Kafka] Consumer subscribed to', config.kafka.topic);

    await this._consumer.run({
      partitionsConsumedConcurrently: config.kafka.numPartitions,
      eachMessage: async ({ topic, partition, message, heartbeat }) => {
        const t0 = Date.now();
        try {
          const raw = message.value ? message.value.toString('utf8') : null;
          if (!raw) return;
          const payload = JSON.parse(raw);
          const offset  = Number(message.offset);
          await onMessage({ partition, offset, payload, message });
          this._metrics.totalConsumed++;
          this._trackThroughput();
        } catch (err) {
          console.error('[Kafka] Consumer error in partition', partition, ':', err.message);
        }
      },
    });

    console.log('[Kafka] Consumer running');
  }

  // ── Produce ──────────────────────────────────────────────────
  async produce(key, value) {
    const t0 = process.hrtime.bigint();

    // KafkaJS DefaultPartitioner uses murmur2(key) % numPartitions
    // when a string key is provided — identical to Kafka Java client.
    await this._producer.send({
      topic:    config.kafka.topic,
      messages: [{
        key:   key,                           // string → murmur2 partition assignment
        value: JSON.stringify(value),         // JSON payload
        headers: {
          'content-type': 'application/json',
          'x-produced-at': String(Date.now()),
        },
      }],
      acks: -1,   // all ISR must ack (strongest guarantee)
    });

    const latencyUs = Number(process.hrtime.bigint() - t0) / 1000;
    this._metrics.totalProduced++;
    this._metrics.produceLatencies.push(latencyUs);
    if (this._metrics.produceLatencies.length > 1000) this._metrics.produceLatencies.shift();
    this._trackThroughput();

    return { latencyUs };
  }

  // ── Stats ────────────────────────────────────────────────────
  async getStats() {
    let partitionDetails = [];
    try {
      const meta = await this._admin.fetchTopicMetadata({ topics: [config.kafka.topic] });
      const topic = meta.topics.find(t => t.name === config.kafka.topic);
      if (topic) {
        partitionDetails = topic.partitions.map(p => ({
          id:     p.partitionId,
          leader: p.leaderId,
          isr:    p.isr.length,
        }));
      }
    } catch (_) {}

    return {
      brokers:           config.kafka.brokers.join(', '),
      numPartitions:     config.kafka.numPartitions,
      topic:             config.kafka.topic,
      consumerGroup:     config.kafka.consumerGroupId,
      totalProduced:     this._metrics.totalProduced,
      totalConsumed:     this._metrics.totalConsumed,
      throughputMsgSec:  this._currentThroughput(),
      avgProduceLatencyUs: this._avgProduceLatency().toFixed(1),
      partitions:        partitionDetails,
    };
  }

  // ── Graceful disconnect ──────────────────────────────────────
  async disconnect() {
    try { if (this._consumer) await this._consumer.disconnect(); } catch (_) {}
    try { if (this._producer) await this._producer.disconnect(); } catch (_) {}
    try { if (this._admin)    await this._admin.disconnect();    } catch (_) {}
    console.log('[Kafka] Disconnected');
  }

  // ── Internal helpers ─────────────────────────────────────────
  _trackThroughput() {
    const now = Date.now();
    this._metrics.throughputWindow.push({ ts: now, count: 1 });
    const cutoff = now - 10000;
    this._metrics.throughputWindow = this._metrics.throughputWindow.filter(s => s.ts >= cutoff);
  }

  _currentThroughput() {
    const now = Date.now();
    return this._metrics.throughputWindow.filter(s => s.ts >= now - 1000).length;
  }

  _avgProduceLatency() {
    const lats = this._metrics.produceLatencies;
    if (!lats.length) return 0;
    return lats.reduce((a, b) => a + b, 0) / lats.length;
  }
}

module.exports = KafkaClient;
