/**
 * FILE: test/broadcaster.test.js
 * PURPOSE: Verify WebSocketBroadcaster against a real HTTP server and real ws clients: INITIAL_SNAPSHOT on connect,
 * identical fan-out text to every client, accurate clientCount, and no new connections after close().
 * CONNECTS TO: src/ws/WebSocketBroadcaster.js, src/state/SnapshotCache.js, ws (WebSocket client)
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { WebSocket } from 'ws';
import { WebSocketBroadcaster } from '../src/ws/WebSocketBroadcaster.js';
import { SnapshotCache } from '../src/state/SnapshotCache.js';

const SNAPSHOT_KEYS = ['ambulance', 'roadUsers', 'junctions', 'alerts', 'smsAlerts', 'stats'];

/** Resolves once the next message arrives on ws, returning the raw text. */
function nextText(ws) {
  return new Promise((resolve, reject) => {
    ws.once('message', (data) => resolve(data.toString()));
    ws.once('error', reject);
  });
}

/** Resolves once ws is open. Rejects if it errors first. */
function opened(ws) {
  return new Promise((resolve, reject) => {
    ws.once('open', resolve);
    ws.once('error', reject);
  });
}

/** Polls predicate every 10 ms until true or 2 s elapse. */
async function waitFor(predicate, label) {
  const deadline = Date.now() + 2000;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${label}`);
    await new Promise((r) => setTimeout(r, 10));
  }
}

describe('WebSocketBroadcaster', () => {
  let server;
  let broadcaster;
  let port;
  const clients = [];

  before(async () => {
    server = http.createServer();
    broadcaster = new WebSocketBroadcaster({ server, cache: new SnapshotCache() });
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    port = server.address().port;
  });

  after(async () => {
    for (const ws of clients) {
      ws.terminate();
    }
    broadcaster.close();
    await new Promise((resolve) => server.close(resolve));
  });

  /** Opens a client and waits for its INITIAL_SNAPSHOT. Returns the client and parsed snapshot envelope. */
  async function connectClient() {
    const ws = new WebSocket(`ws://127.0.0.1:${port}`);
    clients.push(ws);
    const firstText = nextText(ws);
    await opened(ws);
    const envelope = JSON.parse(await firstText);
    return { ws, envelope };
  }

  it('sends INITIAL_SNAPSHOT with the six snapshot keys on connect', async () => {
    const { envelope } = await connectClient();
    assert.equal(envelope.type, 'INITIAL_SNAPSHOT');
    assert.deepEqual(Object.keys(envelope.data).sort(), [...SNAPSHOT_KEYS].sort());
    assert.equal(Array.isArray(envelope.data.roadUsers), true);
    assert.equal(Array.isArray(envelope.data.alerts), true);
    assert.equal(Array.isArray(envelope.data.junctions), true);
    assert.equal(Array.isArray(envelope.data.smsAlerts), false);
  });

  it('sends the same envelope text to every connected client', async () => {
    const first = await connectClient();
    const second = await connectClient();
    const received = [nextText(first.ws), nextText(second.ws)];

    const envelope = { type: 'ROUTED_ALERT', data: { alert_id: 'ALT-1', recipient_id: 'U-1', segment_id: 'SEG-01' } };
    broadcaster.broadcast(envelope);

    const [textA, textB] = await Promise.all(received);
    assert.equal(textA, textB);
    assert.deepEqual(JSON.parse(textA), envelope);
  });

  it('clientCount matches the number of open clients and drops when one closes', async () => {
    const baseline = broadcaster.clientCount();
    const a = await connectClient();
    const b = await connectClient();
    assert.equal(broadcaster.clientCount(), baseline + 2);

    const closed = new Promise((resolve) => a.ws.once('close', resolve));
    a.ws.close();
    await closed;
    await waitFor(() => broadcaster.clientCount() === baseline + 1, 'clientCount to drop');
    assert.equal(broadcaster.clientCount(), baseline + 1);
    b.ws.terminate();
  });

  it('close() stops the broadcaster accepting new WebSocket connections', async () => {
    const isolatedServer = http.createServer();
    const isolated = new WebSocketBroadcaster({ server: isolatedServer, cache: new SnapshotCache() });
    await new Promise((resolve) => isolatedServer.listen(0, '127.0.0.1', resolve));
    const isolatedPort = isolatedServer.address().port;

    isolated.close();
    const ws = new WebSocket(`ws://127.0.0.1:${isolatedPort}`);
    // After close() the upgrade is never answered, so the client may hang; a timeout records "no open".
    const outcome = await Promise.race([
      new Promise((resolve) => {
        ws.once('open', () => resolve('open'));
        ws.once('error', () => resolve('error'));
        ws.once('close', () => resolve('close'));
      }),
      new Promise((resolve) => setTimeout(() => resolve('timeout'), 500)),
    ]);
    assert.notEqual(outcome, 'open');
    ws.terminate();

    isolatedServer.closeAllConnections();
    await new Promise((resolve) => isolatedServer.close(resolve));
  });
});
