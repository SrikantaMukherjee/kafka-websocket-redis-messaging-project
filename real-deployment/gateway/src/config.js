'use strict';

/**
 * config.js
 * All runtime configuration read from environment variables.
 * Defaults are set for local Docker Compose usage.
 */

module.exports = {
  // ── Gateway ────────────────────────────────────────────────
  port: parseInt(process.env.GATEWAY_PORT || '3001', 10),

  // ── Kafka ──────────────────────────────────────────────────
  kafka: {
    // Comma-separated list: "kafka:9092" inside Docker, "localhost:9092" from host
    brokers: (process.env.KAFKA_BROKERS || 'kafka:9092').split(',').map(s => s.trim()),
    clientId: 'kafkachat-gateway',
    topic: process.env.KAFKA_TOPIC || 'chat.messages',
    numPartitions: parseInt(process.env.KAFKA_NUM_PARTITIONS || '16', 10),
    consumerGroupId: process.env.KAFKA_CONSUMER_GROUP || 'chat-consumers',

    // Producer settings tuned for low latency
    producer: {
      // Wait at most 5ms to batch messages (low latency mode)
      lingerMs: 5,
      // Compress with snappy for throughput, none for lowest latency
      compression: 0,  // CompressionTypes.None
      // Idempotent producer: exactly-once delivery
      idempotent: true,
      // Required acks: all in-sync replicas must acknowledge
      acks: -1,
    },

    // Consumer settings
    consumer: {
      // Start from earliest if no committed offset
      fromBeginning: false,
      // How many messages to fetch per partition per request
      maxBytesPerPartition: 1048576, // 1MB
      // Min bytes to wait for before returning (1 = return ASAP)
      minBytes: 1,
      // Max wait even if minBytes not met
      maxWaitTimeInMs: 20,
      // Commit offsets automatically every 5s
      autoCommitInterval: 5000,
    },

    // Retry / connection settings
    retry: {
      initialRetryTime: 300,
      retries: 10,
    },
    connectionTimeout: 10000,
    requestTimeout: 30000,
  },

  // ── Redis ──────────────────────────────────────────────────
  redis: {
    // Full URL: redis://:password@host:port/db
    url: process.env.REDIS_URL || 'redis://:kafkachat_redis_secret@redis:6379',

    // Key TTL for user presence (10 minutes — refresh on activity)
    presenceTTLSeconds: 600,

    // ioredis connection options
    options: {
      maxRetriesPerRequest: 3,
      enableReadyCheck: true,
      lazyConnect: false,
      retryStrategy(times) {
        if (times > 10) return null; // stop retrying
        return Math.min(times * 200, 2000);
      },
    },
  },
};
