/**
 * FILE: src/ws/WebSocketBroadcaster.js
 * PURPOSE: Serves the browser WebSocket endpoint on the shared HTTP server. Sends each new
 *          client the initial snapshot and fans out every later envelope to open clients.
 * CONNECTS TO: src/state/SnapshotCache.js (initial snapshot source), src/index.js (owns the
 *              HTTP server, wiring and shutdown), ws
 */
import { WebSocketServer, WebSocket } from 'ws';

/**
 * Owns the WebSocket server attached to an existing HTTP server. Accepts connections on any path.
 */
export class WebSocketBroadcaster {
  /**
   * @param {{
   *   server: import('node:http').Server,
   *   cache: { getInitialSnapshot: () => object }
   * }} options
   */
  constructor({ server, cache }) {
    this.cache = cache;
    this.wss = new WebSocketServer({ server });
    this.wss.on('connection', (socket) => this.handleConnection(socket));
  }

  /**
   * Sends the initial snapshot to one newly connected socket only.
   * @param {import('ws').WebSocket} socket
   * @returns {void}
   */
  handleConnection(socket) {
    // ws emits 'error' on the socket for protocol faults; without a listener that crashes the process.
    socket.on('error', () => {});
    try {
      socket.send(JSON.stringify({ type: 'INITIAL_SNAPSHOT', data: this.cache.getInitialSnapshot() }));
    } catch {
      socket.terminate();
    }
  }

  /**
   * Sends one envelope to every open client. The payload is serialised once; a socket that
   * throws on send is skipped so it cannot block the others.
   * @param {{ type: string, data: unknown }} envelope
   * @returns {void}
   */
  broadcast(envelope) {
    const payload = JSON.stringify(envelope);
    for (const client of this.wss.clients) {
      if (client.readyState !== WebSocket.OPEN) continue;
      try {
        client.send(payload);
      } catch {
        // A broken socket is cleaned up by ws itself; skipping it keeps the fan-out going.
      }
    }
  }

  /**
   * Counts clients whose connection is currently open.
   * @returns {number}
   */
  clientCount() {
    let count = 0;
    for (const client of this.wss.clients) {
      if (client.readyState === WebSocket.OPEN) count += 1;
    }
    return count;
  }

  /**
   * Closes the WebSocket server. The HTTP server is closed by the caller.
   * @returns {void}
   */
  close() {
    this.wss.close();
  }
}
