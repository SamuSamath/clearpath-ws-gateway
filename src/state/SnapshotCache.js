/**
 * FILE: src/state/SnapshotCache.js
 * PURPOSE: In-memory state for the gateway: latest ambulance, road users, junctions,
 *          active alerts, first-SMS-per-recipient alerts and pipeline counters.
 *          Produces the INITIAL_SNAPSHOT payload and the PIPELINE_STATS payload.
 * CONNECTS TO: src/messaging/KafkaAlertConsumer.js (writes), src/ws/WebSocketBroadcaster.js
 *              (reads snapshot), src/api/GatewayHttpServer.js (counts, reset),
 *              src/index.js (stats timer). Imports nothing external.
 */

const INGEST_WINDOW_MS = 5000;

/**
 * Copies a Map into a plain object keyed by its keys.
 * @param {Map<string, unknown>} map
 * @returns {Record<string, unknown>}
 */
function mapToObject(map) {
  return Object.fromEntries(map);
}

/**
 * Keeps the latest state of every entity and the pipeline counters.
 * Holds no I/O; the caller supplies the clock so tests can control time.
 */
export class SnapshotCache {
  /**
   * @param {{ now?: () => number }} [options] `now` returns epoch milliseconds.
   */
  constructor({ now = () => Date.now() } = {}) {
    this.now = now;
    this.ambulance = null;
    /** @type {Map<string, object>} user_id -> RoadUserState */
    this.roadUsers = new Map();
    /** @type {Map<string, object>} junction_id -> JunctionState */
    this.junctions = new Map();
    /** @type {Map<string, object>} recipient_id -> RoutedAlert, non-CLEARED only */
    this.alerts = new Map();
    /** @type {Map<string, object>} recipient_id -> first RoutedAlert with send_sms_now true; survives CLEARED */
    this.smsAlerts = new Map();
    this.corridor_matched = 0;
    this.off_route_dropped = 0;
    this.sms_deduplicated = 0;
    this.latencyMs = 0;
    /** @type {number[]} epoch ms of recent ingested events */
    this.ingestTimes = [];
  }

  /**
   * Stores the latest ambulance telemetry and updates end-to-end latency.
   * An unparseable timestamp leaves latency unchanged rather than emitting NaN.
   * @param {object} telemetry AmbulanceTelemetry
   */
  setAmbulance(telemetry) {
    this.ambulance = telemetry;
    const eventMs = Date.parse(telemetry.timestamp);
    if (!Number.isNaN(eventMs)) {
      this.latencyMs = Math.max(0, this.now() - eventMs);
    }
  }

  /**
   * Stores a road-user state and counts it as corridor-matched or off-route.
   * @param {object} user RoadUserState
   */
  upsertRoadUser(user) {
    this.roadUsers.set(user.user_id, user);
    if (String(user.segment_id).startsWith('SEG-')) {
      this.corridor_matched++;
    } else {
      this.off_route_dropped++;
    }
  }

  /**
   * Stores the latest junction state, replacing any previous state for the same id.
   * @param {object} junction JunctionState
   */
  upsertJunction(junction) {
    this.junctions.set(junction.junction_id, junction);
  }

  /**
   * Applies a routed alert. CLEARED removes the active alert but never touches
   * smsAlerts, because the SMS already delivered stays on record.
   * sms_deduplicated counts only non-CLEARED alerts with send_sms_now === false.
   * @param {object} alert RoutedAlert
   */
  applyAlert(alert) {
    if (alert.severity === 'CLEARED') {
      this.alerts.delete(alert.recipient_id);
      return;
    }
    this.alerts.set(alert.recipient_id, alert);
    if (alert.send_sms_now === false) {
      this.sms_deduplicated++;
    }
    if (alert.send_sms_now === true && !this.smsAlerts.has(alert.recipient_id)) {
      this.smsAlerts.set(alert.recipient_id, alert);
    }
  }

  /**
   * Records one ingested event and prunes timestamps older than the window.
   */
  recordIngest() {
    const t = this.now();
    this.ingestTimes.push(t);
    const cutoff = t - INGEST_WINDOW_MS;
    while (this.ingestTimes.length > 0 && this.ingestTimes[0] < cutoff) {
      this.ingestTimes.shift();
    }
  }

  /**
   * Builds the PIPELINE_STATS payload. Exactly six keys.
   * @returns {{ingested_events_per_sec: number, corridor_matched: number, off_route_dropped: number, sms_deduplicated: number, latency_ms: number, timestamp: string}}
   */
  getStats() {
    const t = this.now();
    const cutoff = t - INGEST_WINDOW_MS;
    const recent = this.ingestTimes.filter((ts) => ts >= cutoff).length;
    return {
      ingested_events_per_sec: Number((recent / (INGEST_WINDOW_MS / 1000)).toFixed(1)),
      corridor_matched: this.corridor_matched,
      off_route_dropped: this.off_route_dropped,
      sms_deduplicated: this.sms_deduplicated,
      latency_ms: this.latencyMs,
      timestamp: new Date(t).toISOString(),
    };
  }

  /**
   * Builds the INITIAL_SNAPSHOT payload sent to a newly connected client. Exactly six keys.
   * @returns {{ambulance: object|null, roadUsers: object[], junctions: object[], alerts: object[], smsAlerts: Record<string, object>, stats: object}}
   */
  getInitialSnapshot() {
    return {
      ambulance: this.ambulance,
      roadUsers: [...this.roadUsers.values()],
      junctions: [...this.junctions.values()],
      alerts: [...this.alerts.values()],
      smsAlerts: mapToObject(this.smsAlerts),
      stats: this.getStats(),
    };
  }

  /**
   * Returns entity counts for the health endpoint.
   * @returns {{cachedRoadUsers: number, activeAlerts: number, junctions: number}}
   */
  counts() {
    return {
      cachedRoadUsers: this.roadUsers.size,
      activeAlerts: this.alerts.size,
      junctions: this.junctions.size,
    };
  }

  /**
   * Clears alerts, SMS record, ingest window and counters after a simulator reset.
   * Road users, junctions and the ambulance are kept because the simulator republishes them.
   */
  resetAlertsAndMetrics() {
    this.alerts.clear();
    this.smsAlerts.clear();
    this.ingestTimes = [];
    this.corridor_matched = 0;
    this.off_route_dropped = 0;
    this.sms_deduplicated = 0;
    this.latencyMs = 0;
  }
}
