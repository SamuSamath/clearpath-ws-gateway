import 'dotenv/config';

/**
 * FILE: src/index.js
 * PURPOSE: Composition root. Wires config, snapshot cache, Kafka consumer, micro-batcher,
 *          WebSocket broadcaster and HTTP API, emits periodic pipeline stats, and shuts
 *          everything down on SIGINT/SIGTERM.
 * CONNECTS TO: src/config/env.js, src/state/SnapshotCache.js, src/ws/WebSocketBroadcaster.js,
 *              src/api/GatewayHttpServer.js, src/messaging/KafkaAlertConsumer.js,
 *              src/messaging/RoadUserBatcher.js
 */
import { createServer } from 'node:http';
import { loadConfig } from './config/env.js';
import { SnapshotCache } from './state/SnapshotCache.js';
import { WebSocketBroadcaster } from './ws/WebSocketBroadcaster.js';
import { createGatewayApp } from './api/GatewayHttpServer.js';
import { KafkaAlertConsumer } from './messaging/KafkaAlertConsumer.js';
import { RoadUserBatcher } from './messaging/RoadUserBatcher.js';

const SHUTDOWN_SIGNALS = ['SIGINT', 'SIGTERM'];
const STATS_INTERVAL_MS = 2000;

/**
 * Registers graceful shutdown for SIGINT/SIGTERM. Stops the stats timer, flushes pending
 * road-user ticks, closes WebSocket and HTTP servers, disconnects Kafka, then exits 0.
 * A second signal while shutting down is ignored.
 * @param {{ statsTimer: NodeJS.Timeout, batcher: RoadUserBatcher, broadcaster: WebSocketBroadcaster, server: import('node:http').Server, consumer: KafkaAlertConsumer }} parts
 * @returns {void}
 */
function registerShutdown({ statsTimer, batcher, broadcaster, server, consumer }) {
  let shuttingDown = false;
  const shutdown = async (signal) => {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`[gateway] ${signal} received, shutting down`);
    clearInterval(statsTimer);
    batcher.flushNow();
    broadcaster.close();
    server.close();
    await consumer.disconnect();
    process.exit(0);
  };
  for (const signal of SHUTDOWN_SIGNALS) {
    process.on(signal, () => {
      shutdown(signal).catch((err) => {
        console.error('[gateway] shutdown error:', err.message);
        process.exit(1);
      });
    });
  }
}

/**
 * Starts the gateway: loads config, connects Kafka, serves HTTP and WebSocket clients,
 * and broadcasts pipeline stats every 2 seconds.
 * @returns {Promise<void>}
 */
async function main() {
  const config = loadConfig();
  const cache = new SnapshotCache();

  // broadcaster is assigned after the server exists; the lazy closure is safe because
  // HTTP requests only arrive after server.listen.
  let broadcaster;
  const app = createGatewayApp({
    cache,
    simulatorUrl: config.simulatorUrl,
    clientCount: () => broadcaster.clientCount(),
  });
  const server = createServer(app);
  broadcaster = new WebSocketBroadcaster({ server, cache });

  const batcher = new RoadUserBatcher({
    onFlush: (users) => broadcaster.broadcast({ type: 'ROAD_USERS_TICK', data: users }),
  });
  const consumer = new KafkaAlertConsumer({
    config,
    cache,
    broadcast: (envelope) => broadcaster.broadcast(envelope),
    batcher,
  });

  await consumer.connect();
  server.listen(config.port, () => {
    console.log(`[gateway] listening on :${config.port}`);
  });
  const statsTimer = setInterval(() => {
    broadcaster.broadcast({ type: 'PIPELINE_STATS', data: cache.getStats() });
  }, STATS_INTERVAL_MS);

  registerShutdown({ statsTimer, batcher, broadcaster, server, consumer });
}

main().catch((err) => {
  console.error('[gateway] fatal:', err.message);
  process.exit(1);
});
