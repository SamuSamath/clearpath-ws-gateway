/**
 * FILE: src/messaging/KafkaAlertConsumer.js
 * PURPOSE: Consumes the ambulance, road-user, junction and routed-alert topics and updates the
 *          cache, then broadcasts each change to browsers. Road-user updates go through the batcher.
 * CONNECTS TO: src/config/env.js (config shape), src/state/SnapshotCache.js (state writes),
 *              src/messaging/RoadUserBatcher.js (micro-batched road users), src/index.js
 *              (composition root and broadcast wiring), kafkajs
 */
import { Kafka } from 'kafkajs';

/**
 * Builds kafkajs client options from loaded config. Returns fresh, mutable copies because
 * kafkajs writes authenticationProvider onto the sasl object and the loaded config is frozen.
 * @param {{ teamPrefix: string, kafka: { brokers: string[], ssl: false | object, sasl: object } }} config
 * @returns {{ clientId: string, brokers: string[], ssl: false | object, sasl: object }}
 */
export function buildKafkaOptions(config) {
  const { brokers, ssl, sasl } = config.kafka;
  return {
    clientId: `${config.teamPrefix}ws-gateway`,
    brokers: [...brokers],
    ssl: typeof ssl === 'object' && ssl !== null ? { ...ssl } : ssl,
    sasl: { ...sasl },
  };
}

/**
 * Builds the team-scoped topic names the gateway subscribes to.
 * @param {string} teamPrefix
 * @returns {Readonly<{ telemetry: string, roadUsers: string, junctions: string, alerts: string }>}
 */
function buildTopics(teamPrefix) {
  return Object.freeze({
    telemetry: `${teamPrefix}.ambulance-telemetry`,
    roadUsers: `${teamPrefix}.road-users-state`,
    junctions: `${teamPrefix}.junction-state`,
    alerts: `${teamPrefix}.routed-alerts`,
  });
}

/**
 * Consumes the four input topics and pushes each change into the cache and to browsers.
 * Per-message errors are logged by message only; the consumer keeps running.
 */
export class KafkaAlertConsumer {
  /**
   * @param {{
   *   config: object,
   *   cache: object,
   *   broadcast: (envelope: { type: string, data: unknown }) => void,
   *   batcher: { add: (user: object) => void, flushNow: () => void },
   *   kafka?: { consumer: (options: object) => object }
   * }} options
   *   `kafka` is optional: tests inject a fake, production builds the client from `config`.
   */
  constructor({ config, cache, broadcast, batcher, kafka }) {
    const client = kafka ?? new Kafka(buildKafkaOptions(config));
    this.cache = cache;
    this.broadcast = broadcast;
    this.batcher = batcher;
    this.topics = buildTopics(config.teamPrefix);
    this.consumer = client.consumer({ groupId: `${config.teamPrefix}ws-gateway-group` });
  }

  /**
   * Connects the consumer, subscribes to the four topics and starts the message loop.
   * @returns {Promise<void>}
   */
  async connect() {
    await this.consumer.connect();
    await this.consumer.subscribe({
      topics: [this.topics.telemetry, this.topics.roadUsers, this.topics.junctions, this.topics.alerts],
      fromBeginning: false,
    });
    await this.consumer.run({ eachMessage: (payload) => this.handleMessage(payload) });
  }

  /**
   * Flushes pending road-user updates so none are lost, then disconnects the consumer.
   * @returns {Promise<void>}
   */
  async disconnect() {
    this.batcher.flushNow();
    await this.consumer.disconnect();
  }

  /**
   * Parses one Kafka message and routes it. Malformed JSON is skipped after logging the topic only.
   * @param {{ topic: string, message: { value: Buffer | null } }} payload
   * @returns {Promise<void>}
   */
  async handleMessage({ topic, message }) {
    let parsed;
    try {
      parsed = JSON.parse(message.value.toString());
    } catch {
      // Logs the topic only: JSON.parse error text can echo part of the payload.
      console.error(`[gateway] skipped malformed JSON from ${topic}`);
      return;
    }
    this.cache.recordIngest();
    try {
      this.route(topic, parsed);
    } catch (err) {
      console.error(`[gateway] failed to process message from ${topic}: ${err.message}`);
    }
  }

  /**
   * Applies one parsed payload to the cache and broadcasts it. Unknown topics are ignored.
   * @param {string} topic
   * @param {any} obj
   * @returns {void}
   */
  route(topic, obj) {
    const t = this.topics;
    if (topic === t.telemetry) {
      this.cache.setAmbulance(obj);
      this.broadcast({ type: 'TELEMETRY_TICK', data: obj });
    } else if (topic === t.roadUsers) {
      this.cache.upsertRoadUser(obj);
      this.batcher.add(obj);
    } else if (topic === t.junctions) {
      this.cache.upsertJunction(obj);
      this.broadcast({ type: 'JUNCTION_UPDATE', data: obj });
    } else if (topic === t.alerts) {
      this.cache.applyAlert(obj);
      this.broadcast({ type: 'ROUTED_ALERT', data: obj });
    }
  }
}
