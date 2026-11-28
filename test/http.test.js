/**
 * FILE: test/http.test.js
 * PURPOSE: Verify GatewayHttpServer routes over real HTTP with a recording fake fetchFn: health payload, request
 * forwarding (URL, method, body), cache reset only on upstream 2xx, 502 mapping, and 400 for malformed JSON.
 * CONNECTS TO: src/api/GatewayHttpServer.js (createGatewayApp), src/state/SnapshotCache.js
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { createGatewayApp } from '../src/api/GatewayHttpServer.js';
import { SnapshotCache } from '../src/state/SnapshotCache.js';

const SIM = 'http://sim.test:9000';
const HEALTH_KEYS = ['activeAlerts', 'cachedRoadUsers', 'connectedClients', 'simulatorUrl', 'status'];

/**
 * Fake fetch that records each upstream call and replies with a configurable Response.
 * @returns {{ calls: object[], reply: { status: number, body: string | null, throws: boolean }, fetchFn: Function }}
 */
function fakeFetch() {
  const state = { calls: [], reply: { status: 200, body: '{}', throws: false } };
  state.fetchFn = async (url, init) => {
    state.calls.push({
      url,
      method: init.method,
      headers: init.headers,
      body: init.body === undefined ? undefined : JSON.parse(init.body),
    });
    if (state.reply.throws) throw new TypeError('fetch failed');
    return new Response(state.reply.body, {
      status: state.reply.status,
      headers: { 'Content-Type': 'application/json' },
    });
  };
  return state;
}

/** POSTs a JSON string body to a path on the gateway. */
function post(base, path, rawBody) {
  return fetch(`${base}${path}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: rawBody,
  });
}

/** POSTs an object as JSON to a path on the gateway. */
function postJson(base, path, obj) {
  return post(base, path, JSON.stringify(obj));
}

describe('GatewayHttpServer', () => {
  let server;
  let base;
  let cache;
  let upstream;

  before(async () => {
    cache = new SnapshotCache();
    upstream = fakeFetch();
    const app = createGatewayApp({
      cache,
      simulatorUrl: SIM,
      clientCount: () => 3,
      fetchFn: upstream.fetchFn,
    });
    server = app.listen(0, '127.0.0.1');
    await new Promise((resolve) => server.once('listening', resolve));
    base = `http://127.0.0.1:${server.address().port}`;
  });

  after(async () => {
    await new Promise((resolve) => server.close(resolve));
  });

  it('GET /health reports status, client count, cache counts and simulator URL', async () => {
    const res = await fetch(`${base}/health`);
    assert.equal(res.status, 200);
    const body = await res.json();
    assert.deepEqual(Object.keys(body).sort(), HEALTH_KEYS);
    assert.equal(body.status, 'ok');
    assert.equal(body.connectedClients, 3);
    assert.equal(body.cachedRoadUsers, 0);
    assert.equal(body.activeAlerts, 0);
    assert.equal(body.simulatorUrl, SIM);
  });

  it('POST /api/emergency forwards { active: true } to the simulator emergency endpoint', async () => {
    upstream.calls.length = 0;
    upstream.reply = { status: 200, body: '{"ok":true}', throws: false };
    const res = await postJson(base, '/api/emergency', { active: true });
    assert.equal(res.status, 200);
    assert.deepEqual(await res.json(), { ok: true });
    assert.equal(upstream.calls.length, 1);
    assert.equal(upstream.calls[0].url, `${SIM}/api/emergency`);
    assert.equal(upstream.calls[0].method, 'POST');
    assert.equal(upstream.calls[0].headers['Content-Type'], 'application/json');
    assert.deepEqual(upstream.calls[0].body, { active: true });
  });

  it('POST /api/sim/speed forwards speed_kmh 0 as a pause', async () => {
    upstream.calls.length = 0;
    upstream.reply = { status: 200, body: '{}', throws: false };
    await postJson(base, '/api/sim/speed', { speed_kmh: 0 });
    assert.equal(upstream.calls[0].url, `${SIM}/api/sim/speed`);
    assert.deepEqual(upstream.calls[0].body, { speed_kmh: 0 });
  });

  it('POST /api/sim/reset clears alerts and metrics when upstream returns 2xx', async () => {
    cache.upsertRoadUser({ user_id: 'U-1', segment_id: 'SEG-01' });
    cache.applyAlert({ alert_id: 'ALT-1', recipient_id: 'U-1', segment_id: 'SEG-01', severity: 'EARLY_WARNING', send_sms_now: true });
    upstream.calls.length = 0;
    upstream.reply = { status: 200, body: '{"reset":true}', throws: false };

    const res = await postJson(base, '/api/sim/reset', {});
    assert.equal(res.status, 200);
    assert.deepEqual(await res.json(), { reset: true });
    assert.equal(upstream.calls[0].url, `${SIM}/api/sim/reset`);
    assert.deepEqual(upstream.calls[0].body, {});

    const counts = cache.counts();
    assert.equal(counts.activeAlerts, 0);
    assert.equal(counts.cachedRoadUsers, 1, 'road users survive a reset');
  });

  it('POST /api/sim/reset does not clear the cache and returns 500 when upstream fails', async () => {
    cache.applyAlert({ alert_id: 'ALT-2', recipient_id: 'U-2', segment_id: 'SEG-01', severity: 'EARLY_WARNING', send_sms_now: true });
    const activeBefore = cache.counts().activeAlerts;
    upstream.calls.length = 0;
    upstream.reply = { status: 500, body: '{"error":"boom"}', throws: false };

    const res = await postJson(base, '/api/sim/reset', {});
    assert.equal(res.status, 500);
    assert.deepEqual(await res.json(), { error: 'boom' });
    assert.equal(cache.counts().activeAlerts, activeBefore);
  });

  it('POST /api/junction/:id/clear forwards cleared_by to the encoded junction path', async () => {
    upstream.calls.length = 0;
    upstream.reply = { status: 200, body: '{}', throws: false };
    await postJson(base, '/api/junction/JNC-02/clear', { cleared_by: 'u' });
    assert.equal(upstream.calls[0].url, `${SIM}/api/junction/JNC-02/clear`);
    assert.deepEqual(upstream.calls[0].body, { cleared_by: 'u' });
  });

  it('POST /api/gps/live passes extra keys through unchanged', async () => {
    upstream.calls.length = 0;
    upstream.reply = { status: 200, body: '{}', throws: false };
    const payload = { ambulance_id: 'AMB-1', latitude: 1.5, longitude: 103.8, extra_key: { nested: [1, 2] } };
    await postJson(base, '/api/gps/live', payload);
    assert.equal(upstream.calls[0].url, `${SIM}/api/gps/live`);
    assert.deepEqual(upstream.calls[0].body, payload);
  });

  it('returns 502 simulator unreachable when fetch throws', async () => {
    upstream.calls.length = 0;
    upstream.reply = { status: 200, body: '{}', throws: true };
    const res = await postJson(base, '/api/emergency', { active: false });
    assert.equal(res.status, 502);
    assert.deepEqual(await res.json(), { error: 'simulator unreachable' });
    upstream.reply = { status: 200, body: '{}', throws: false };
  });

  it('returns 400 malformed JSON body without a stack for invalid JSON', async () => {
    upstream.calls.length = 0;
    const res = await post(base, '/api/emergency', '{bad json');
    assert.equal(res.status, 400);
    const text = await res.text();
    const body = JSON.parse(text);
    assert.deepEqual(body, { error: 'malformed JSON body' });
    assert.equal(text.includes('SyntaxError'), false);
    assert.equal(upstream.calls.length, 0, 'malformed input must never reach the simulator');
  });
});
