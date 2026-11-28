/**
 * FILE: src/api/GatewayHttpServer.js
 * PURPOSE: Express app for the gateway. Serves GET /health from the cache and proxies the
 *          POST control routes to the simulator, with a generic JSON error handler.
 * CONNECTS TO: src/state/SnapshotCache.js (health counts, reset), src/index.js (owns listen and
 *              shutdown), src/ws/WebSocketBroadcaster.js (client count via callback), express, cors
 */
import express from 'express';
import cors from 'cors';

const UNREACHABLE = Object.freeze({ error: 'simulator unreachable' });
const INVALID_RESPONSE = Object.freeze({ error: 'simulator returned an invalid response' });

/**
 * Posts a JSON body to one simulator path. Never throws on upstream problems: a network failure
 * becomes a 502, and a non-JSON upstream body becomes a 502 while keeping the upstream 2xx flag.
 * @param {{ fetchFn: Function, simulatorUrl: string }} deps
 * @param {string} path Simulator path, starting with '/'.
 * @param {object} body JSON body to send.
 * @returns {Promise<{ upstreamOk: boolean, status: number, body: object }>}
 */
async function callSimulator({ fetchFn, simulatorUrl }, path, body) {
  let res;
  try {
    res = await fetchFn(`${simulatorUrl}${path}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });
  } catch {
    return { upstreamOk: false, status: 502, body: { ...UNREACHABLE } };
  }
  const upstreamOk = res.ok;
  try {
    return { upstreamOk, status: res.status, body: await res.json() };
  } catch {
    return { upstreamOk, status: 502, body: { ...INVALID_RESPONSE } };
  }
}

/**
 * Builds a route handler that proxies one request to the simulator and relays the result.
 * @param {{ fetchFn: Function, simulatorUrl: string }} deps
 * @param {{
 *   path: (req: import('express').Request) => string,
 *   body: (req: import('express').Request) => object,
 *   onUpstreamOk?: () => void
 * }} route
 * @returns {(req: import('express').Request, res: import('express').Response) => Promise<void>}
 */
function proxy(deps, { path, body, onUpstreamOk }) {
  return async (req, res) => {
    const result = await callSimulator(deps, path(req), body(req));
    // Only a 2xx upstream means the simulator actually changed state, so only then mirror it.
    if (result.upstreamOk && onUpstreamOk) onUpstreamOk();
    res.status(result.status).json(result.body);
  };
}

/**
 * Registers the health route on the app.
 * @param {import('express').Express} app
 * @param {{ cache: object, simulatorUrl: string, clientCount: () => number }} deps
 * @returns {void}
 */
function registerHealthRoute(app, { cache, simulatorUrl, clientCount }) {
  app.get('/health', (req, res) => {
    const { cachedRoadUsers, activeAlerts } = cache.counts();
    res.status(200).json({
      status: 'ok',
      connectedClients: clientCount(),
      cachedRoadUsers,
      activeAlerts,
      simulatorUrl,
    });
  });
}

/**
 * Registers the simulator proxy routes on the app.
 * @param {import('express').Express} app
 * @param {{ cache: object, fetchFn: Function, simulatorUrl: string }} deps
 * @returns {void}
 */
function registerProxyRoutes(app, { cache, fetchFn, simulatorUrl }) {
  const proxyDeps = { fetchFn, simulatorUrl };
  const passBody = (req) => req.body ?? {};

  app.post('/api/emergency', proxy(proxyDeps, { path: () => '/api/emergency', body: passBody }));
  app.post('/api/sim/speed', proxy(proxyDeps, { path: () => '/api/sim/speed', body: passBody }));
  app.post('/api/sim/reset', proxy(proxyDeps, {
    path: () => '/api/sim/reset',
    body: () => ({}),
    onUpstreamOk: () => cache.resetAlertsAndMetrics(),
  }));
  app.post('/api/junction/:junctionId/clear', proxy(proxyDeps, {
    path: (req) => `/api/junction/${encodeURIComponent(req.params.junctionId)}/clear`,
    body: passBody,
  }));
  app.post('/api/gps/live', proxy(proxyDeps, { path: () => '/api/gps/live', body: passBody }));
}

/**
 * Registers the generic error handler. It must be the last middleware. It logs only the error
 * message and never a stack trace; parse-error messages can echo request bytes, so they are not logged.
 * @param {import('express').Express} app
 * @returns {void}
 */
function registerErrorHandler(app) {
  app.use((err, req, res, next) => {
    if (res.headersSent) return next(err);
    if (err.type === 'entity.parse.failed') {
      res.status(400).json({ error: 'malformed JSON body' });
      return;
    }
    console.error('[gateway] request error:', err.message);
    res.status(500).json({ error: 'internal error' });
  });
}

/**
 * Builds the gateway Express app. Does not listen; the caller owns the server lifecycle.
 * @param {{
 *   cache: {
 *     counts: () => { cachedRoadUsers: number, activeAlerts: number, junctions: number },
 *     resetAlertsAndMetrics: () => void
 *   },
 *   simulatorUrl: string,
 *   clientCount: () => number,
 *   fetchFn?: (url: string, init: object) => Promise<Response>
 * }} options
 * @returns {import('express').Express}
 */
export function createGatewayApp({ cache, simulatorUrl, clientCount, fetchFn = fetch }) {
  const app = express();
  app.use(cors());
  app.use(express.json());
  registerHealthRoute(app, { cache, simulatorUrl, clientCount });
  registerProxyRoutes(app, { cache, fetchFn, simulatorUrl });
  registerErrorHandler(app);
  return app;
}
