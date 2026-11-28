/**
 * FILE: test/snapshot.test.js
 * PURPOSE: Verify SnapshotCache contract: snapshot and stats key sets, alert and SMS bookkeeping,
 * corridor vs off-route counting, latency and ingest-rate maths with an injected clock, and reset semantics.
 * CONNECTS TO: src/state/SnapshotCache.js
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { SnapshotCache } from '../src/state/SnapshotCache.js';

/** Builds a cache with a settable clock. */
function makeCache(start = 0) {
  const clock = { t: start };
  const cache = new SnapshotCache({ now: () => clock.t });
  return { cache, clock };
}

/** Routed alert with sensible defaults. Overrides merge on top. */
const alert = (over = {}) => ({
  alert_id: 'ALT-1',
  recipient_id: 'U-1',
  recipient_type: 'ROAD_USER',
  segment_id: 'SEG-01',
  severity: 'DIRECTIONAL_APPROACH',
  send_sms_now: true,
  sms_text: 'clear the way',
  channels: ['SMS'],
  ...over,
});

/** Road user state on SEG-01 by default. */
const road = (over = {}) => ({
  user_id: 'U-1',
  segment_id: 'SEG-01',
  latitude: 0.005,
  longitude: 0,
  speed_kmh: 0,
  ...over,
});

const SNAPSHOT_KEYS = ['ambulance', 'roadUsers', 'junctions', 'alerts', 'smsAlerts', 'stats'];
const STATS_KEYS = [
  'ingested_events_per_sec',
  'corridor_matched',
  'off_route_dropped',
  'sms_deduplicated',
  'latency_ms',
  'timestamp',
];

describe('SnapshotCache initial snapshot shape', () => {
  it('has exactly the six snapshot keys', () => {
    const { cache } = makeCache();
    assert.deepEqual(Object.keys(cache.getInitialSnapshot()), SNAPSHOT_KEYS);
  });

  it('keys smsAlerts as an object by recipient_id, not as an array', () => {
    const { cache } = makeCache();
    cache.applyAlert(alert({ recipient_id: 'U-7' }));
    const { smsAlerts } = cache.getInitialSnapshot();
    assert.equal(Array.isArray(smsAlerts), false);
    assert.equal(smsAlerts['U-7'].alert_id, 'ALT-1');
  });

  it('returns stats with exactly the six pipeline stat keys', () => {
    const { cache } = makeCache();
    assert.deepEqual(Object.keys(cache.getStats()), STATS_KEYS);
  });
});

describe('SnapshotCache alert bookkeeping', () => {
  it('removes the active alert on CLEARED but keeps the smsAlerts entry', () => {
    const { cache } = makeCache();
    cache.applyAlert(alert({ recipient_id: 'U-1', send_sms_now: true }));
    assert.equal(cache.counts().activeAlerts, 1);

    cache.applyAlert(alert({ recipient_id: 'U-1', severity: 'CLEARED', send_sms_now: false }));
    const snap = cache.getInitialSnapshot();
    assert.equal(cache.counts().activeAlerts, 0);
    assert.deepEqual(snap.alerts, []);
    assert.equal(snap.smsAlerts['U-1'].alert_id, 'ALT-1');
  });

  it('keeps the first send_sms_now=true alert per recipient in smsAlerts', () => {
    const { cache } = makeCache();
    cache.applyAlert(alert({ alert_id: 'FIRST' }));
    cache.applyAlert(alert({ alert_id: 'SECOND' }));
    assert.equal(cache.getInitialSnapshot().smsAlerts['U-1'].alert_id, 'FIRST');
  });

  it('increments sms_deduplicated for a non-CLEARED alert with send_sms_now false', () => {
    const { cache } = makeCache();
    cache.applyAlert(alert({ send_sms_now: true }));
    cache.applyAlert(alert({ send_sms_now: false, sms_text: null }));
    assert.equal(cache.getStats().sms_deduplicated, 1);
  });

  it('does not increment sms_deduplicated for a CLEARED alert with send_sms_now false', () => {
    const { cache } = makeCache();
    cache.applyAlert(alert({ severity: 'CLEARED', send_sms_now: false }));
    assert.equal(cache.getStats().sms_deduplicated, 0);
  });
});

describe('SnapshotCache road-user counters', () => {
  it('counts SEG- segments as corridor_matched', () => {
    const { cache } = makeCache();
    cache.upsertRoadUser(road({ user_id: 'U-1', segment_id: 'SEG-01' }));
    cache.upsertRoadUser(road({ user_id: 'U-2', segment_id: 'SEG-09' }));
    const stats = cache.getStats();
    assert.equal(stats.corridor_matched, 2);
    assert.equal(stats.off_route_dropped, 0);
  });

  it('counts any other segment as off_route_dropped but still stores the user', () => {
    const { cache } = makeCache();
    cache.upsertRoadUser(road({ user_id: 'U-3', segment_id: 'CROSS-01' }));
    assert.equal(cache.getStats().off_route_dropped, 1);
    assert.equal(cache.getStats().corridor_matched, 0);
    assert.equal(cache.counts().cachedRoadUsers, 1);
  });
});

describe('SnapshotCache latency', () => {
  it('computes latency_ms as now minus the telemetry timestamp', () => {
    const { cache, clock } = makeCache(1500);
    cache.setAmbulance({ ambulance_id: 'AMB-1', timestamp: new Date(1000).toISOString() });
    assert.equal(cache.getStats().latency_ms, 500);
    clock.t = 1600;
    assert.equal(cache.getStats().latency_ms, 500, 'latency is recorded on ingest, not recomputed on read');
  });

  it('clamps a future timestamp to 0', () => {
    const { cache } = makeCache(500);
    cache.setAmbulance({ ambulance_id: 'AMB-1', timestamp: new Date(1000).toISOString() });
    assert.equal(cache.getStats().latency_ms, 0);
  });

  it('leaves latency unchanged when the timestamp cannot be parsed', () => {
    const { cache } = makeCache(1500);
    cache.setAmbulance({ ambulance_id: 'AMB-1', timestamp: new Date(1000).toISOString() });
    cache.setAmbulance({ ambulance_id: 'AMB-1', timestamp: 'not-a-date' });
    assert.equal(cache.getStats().latency_ms, 500);
  });
});

describe('SnapshotCache ingest rate', () => {
  it('reports events per second over a 5 s window', () => {
    const { cache, clock } = makeCache(0);
    for (const t of [0, 1000, 2000]) {
      clock.t = t;
      cache.recordIngest();
    }
    clock.t = 2000;
    assert.equal(cache.getStats().ingested_events_per_sec, 0.6);
  });

  it('drops ingest times older than 5 s when recording a new event', () => {
    const { cache, clock } = makeCache(0);
    for (const t of [0, 1000, 2000]) {
      clock.t = t;
      cache.recordIngest();
    }
    clock.t = 9000;
    cache.recordIngest();
    assert.equal(cache.getStats().ingested_events_per_sec, 0.2);
  });
});

describe('SnapshotCache resetAlertsAndMetrics', () => {
  it('clears alerts, smsAlerts and counters but keeps road users, junctions and ambulance', () => {
    const { cache, clock } = makeCache(1500);
    const ambulance = { ambulance_id: 'AMB-1', timestamp: new Date(1000).toISOString() };
    cache.setAmbulance(ambulance);
    cache.upsertRoadUser(road({ user_id: 'U-1', segment_id: 'SEG-01' }));
    cache.upsertRoadUser(road({ user_id: 'U-2', segment_id: 'CROSS-01' }));
    cache.upsertJunction({ junction_id: 'JNC-01', junction_name: 'Main St' });
    cache.applyAlert(alert({ send_sms_now: true }));
    cache.applyAlert(alert({ recipient_id: 'U-2', send_sms_now: false }));
    cache.recordIngest();
    clock.t = 1600;

    cache.resetAlertsAndMetrics();

    const snap = cache.getInitialSnapshot();
    assert.equal(snap.alerts.length, 0);
    assert.deepEqual(snap.smsAlerts, {});
    assert.equal(snap.stats.corridor_matched, 0);
    assert.equal(snap.stats.off_route_dropped, 0);
    assert.equal(snap.stats.sms_deduplicated, 0);
    assert.equal(snap.stats.latency_ms, 0);
    assert.equal(snap.stats.ingested_events_per_sec, 0);
    assert.equal(snap.roadUsers.length, 2);
    assert.equal(snap.junctions.length, 1);
    assert.equal(snap.ambulance, ambulance);
  });
});
