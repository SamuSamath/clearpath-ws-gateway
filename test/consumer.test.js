/**
 * FILE: test/consumer.test.js
 * PURPOSE: Verify KafkaAlertConsumer wiring (group id, four topics, fromBeginning false), per-topic routing
 * into cache, batcher and broadcast, malformed-message tolerance, and buildKafkaOptions cloning of a frozen config.
 * CONNECTS TO: src/messaging/KafkaAlertConsumer.js (buildKafkaOptions, KafkaAlertConsumer)
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { buildKafkaOptions, KafkaAlertConsumer } from '../src/messaging/KafkaAlertConsumer.js';

const P = 'team';
const TOPIC_TELEMETRY = `${P}.ambulance-telemetry`;
const TOPIC_ROAD_USERS = `${P}.road-users-state`;
const TOPIC_JUNCTIONS = `${P}.junction-state`;
const TOPIC_ALERTS = `${P}.routed-alerts`;
const TOPICS = [TOPIC_TELEMETRY, TOPIC_ROAD_USERS, TOPIC_JUNCTIONS, TOPIC_ALERTS];

/**
 * Recursively freezes an object graph so any write in strict mode throws.
 * @template T
 * @param {T} obj
 * @returns {T}
 */
function deepFreeze(obj) {
  for (const value of Object.values(obj)) {
    if (value && typeof value === 'object') deepFreeze(value);
  }
  return Object.freeze(obj);
}

/**
 * Builds a deeply frozen config shaped like loadConfig output.
 * @param {false | object} ssl
 * @returns {object}
 */
function makeConfig(ssl = { rejectUnauthorized: true }) {
  return deepFreeze({
    teamPrefix: P,
    port: 8080,
    simulatorUrl: 'http://localhost:8080',
    kafka: {
      brokers: ['b1:9093', 'b2:9093'],
      ssl,
      sasl: { mechanism: 'plain', username: 'u', password: 'p' },
    },
  });
}

/**
 * Fake kafkajs client that records consumer construction and calls.
 * @returns {{ consumers: object[], consumer: (opts: object) => object }}
 */
function fakeKafka() {
  const consumers = [];
  return {
    consumers,
    consumer(opts) {
      const c = {
        opts,
        subscribed: [],
        eachMessage: null,
        disconnected: false,
        connect: async () => {},
        disconnect: async () => {
          c.disconnected = true;
        },
        subscribe: async (args) => {
          c.subscribed.push(args);
        },
        run: async ({ eachMessage }) => {
          c.eachMessage = eachMessage;
        },
      };
      consumers.push(c);
      return c;
    },
  };
}

/**
 * Fake cache recording every ingest call. Methods mirror SnapshotCache.
 * @returns {object}
 */
function fakeCache() {
  const calls = { ingest: 0, ambulance: [], roadUser: [], junction: [], alert: [] };
  return {
    calls,
    recordIngest() {
      calls.ingest += 1;
    },
    setAmbulance(t) {
      calls.ambulance.push(t);
    },
    upsertRoadUser(u) {
      calls.roadUser.push(u);
    },
    upsertJunction(j) {
      calls.junction.push(j);
    },
    applyAlert(a) {
      calls.alert.push(a);
    },
  };
}

/** Fake batcher recording add() and flushNow() calls. */
function fakeBatcher() {
  const calls = { add: [], flushNow: 0 };
  return {
    calls,
    add(u) {
      calls.add.push(u);
    },
    flushNow() {
      calls.flushNow += 1;
    },
  };
}

/**
 * Builds a consumer against fakes and connects it so the fake consumer exists.
 * @returns {Promise<object>}
 */
async function startConsumer({ kafka = fakeKafka(), cache = fakeCache(), batcher = fakeBatcher(), config = makeConfig() } = {}) {
  const broadcasts = [];
  const consumer = new KafkaAlertConsumer({
    config,
    cache,
    broadcast: (envelope) => broadcasts.push(envelope),
    batcher,
    kafka,
  });
  await consumer.connect();
  return { consumer, kafka, cache, batcher, broadcasts, fake: kafka.consumers[0] };
}

/**
 * Builds a kafkajs-style message payload for handleMessage.
 * @param {string} topic
 * @param {object | string} payload Objects are JSON-encoded; strings are sent verbatim.
 * @returns {{ topic: string, message: { value: Buffer } }}
 */
function msg(topic, payload) {
  const text = typeof payload === 'string' ? payload : JSON.stringify(payload);
  return { topic, message: { value: Buffer.from(text) } };
}

describe('KafkaAlertConsumer wiring', () => {
  it('uses the team-prefixed ws-gateway consumer group', async () => {
    const { fake } = await startConsumer();
    assert.equal(fake.opts.groupId, `${P}ws-gateway-group`);
  });

  it('subscribes to exactly the four topics without fromBeginning', async () => {
    const { fake } = await startConsumer();
    assert.equal(fake.subscribed.length, 1);
    const [args] = fake.subscribed;
    assert.deepEqual([...args.topics].sort(), [...TOPICS].sort());
    assert.equal(args.fromBeginning, false);
  });

  it('routes telemetry to cache.setAmbulance and broadcasts the same object', async () => {
    const { consumer, cache, broadcasts } = await startConsumer();
    const t = { ambulance_id: 'AMB-1', latitude: 0, longitude: 0, emergency_active: true };
    await consumer.handleMessage(msg(TOPIC_TELEMETRY, t));
    assert.equal(cache.calls.ambulance.length, 1);
    assert.deepEqual(cache.calls.ambulance[0], t);
    assert.equal(broadcasts.length, 1);
    assert.equal(broadcasts[0].type, 'TELEMETRY_TICK');
    assert.equal(broadcasts[0].data, cache.calls.ambulance[0]);
  });

  it('routes road users to cache.upsertRoadUser and batcher.add without broadcasting directly', async () => {
    const { consumer, cache, batcher, broadcasts } = await startConsumer();
    const u = { user_id: 'U-1', segment_id: 'SEG-01', latitude: 0, longitude: 0, speed_kmh: 0 };
    await consumer.handleMessage(msg(TOPIC_ROAD_USERS, u));
    assert.deepEqual(cache.calls.roadUser, [u]);
    assert.deepEqual(batcher.calls.add, [u]);
    assert.equal(broadcasts.length, 0);
  });

  it('routes junction updates to cache.upsertJunction and broadcasts JUNCTION_UPDATE', async () => {
    const { consumer, cache, broadcasts } = await startConsumer();
    const j = { junction_id: 'JNC-01', junction_name: 'Main St', latitude: 0.01, longitude: 0 };
    await consumer.handleMessage(msg(TOPIC_JUNCTIONS, j));
    assert.deepEqual(cache.calls.junction, [j]);
    assert.deepEqual(broadcasts, [{ type: 'JUNCTION_UPDATE', data: j }]);
  });

  it('routes routed alerts to cache.applyAlert and broadcasts ROUTED_ALERT', async () => {
    const { consumer, cache, broadcasts } = await startConsumer();
    const a = { alert_id: 'ALT-1', recipient_id: 'U-1', segment_id: 'SEG-01', severity: 'CLEARED' };
    await consumer.handleMessage(msg(TOPIC_ALERTS, a));
    assert.deepEqual(cache.calls.alert, [a]);
    assert.deepEqual(broadcasts, [{ type: 'ROUTED_ALERT', data: a }]);
  });

  it('does not throw on malformed JSON and broadcasts nothing', async () => {
    const { consumer, cache, batcher, broadcasts } = await startConsumer();
    await assert.doesNotReject(async () => consumer.handleMessage(msg(TOPIC_TELEMETRY, '{not json')));
    assert.equal(cache.calls.ambulance.length, 0);
    assert.equal(broadcasts.length, 0);
    assert.equal(batcher.calls.add.length, 0);
  });

  it('disconnect flushes the batcher and disconnects the Kafka consumer', async () => {
    const { consumer, batcher, fake } = await startConsumer();
    await consumer.disconnect();
    assert.equal(batcher.calls.flushNow, 1);
    assert.equal(fake.disconnected, true);
  });
});

describe('buildKafkaOptions', () => {
  it('returns extensible sasl, ssl and brokers from a deeply frozen config', () => {
    const config = makeConfig();
    const opts = buildKafkaOptions(config);
    assert.equal(Object.isExtensible(opts.sasl), true);
    assert.equal(Object.isExtensible(opts.ssl), true);
    assert.equal(Object.isExtensible(opts.brokers), true);
    assert.notEqual(opts.sasl, config.kafka.sasl);
    assert.notEqual(opts.ssl, config.kafka.ssl);
    opts.sasl.authenticationProvider = () => {};
    assert.equal(typeof opts.sasl.authenticationProvider, 'function');
  });

  it('sets clientId to the team-prefixed ws-gateway name and copies brokers', () => {
    const opts = buildKafkaOptions(makeConfig());
    assert.equal(opts.clientId, `${P}ws-gateway`);
    assert.deepEqual(opts.brokers, ['b1:9093', 'b2:9093']);
  });

  it('passes ssl false through unchanged', () => {
    assert.equal(buildKafkaOptions(makeConfig(false)).ssl, false);
  });
});
