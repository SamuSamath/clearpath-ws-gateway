/**
 * FILE: src/messaging/RoadUserBatcher.js
 * PURPOSE: Micro-batches high-frequency road-user updates so the browser receives one
 *          ROAD_USERS_TICK array per window instead of one frame per Kafka message.
 * CONNECTS TO: src/messaging/KafkaAlertConsumer.js (calls add/flushNow),
 *              src/index.js (wires onFlush to the WebSocket broadcaster).
 *              Timers are injected so tests can drive time manually. Imports nothing external.
 */

/**
 * Collects road-user states and flushes them as one array after a fixed window.
 */
export class RoadUserBatcher {
  /**
   * @param {object} options
   * @param {number} [options.windowMs=50] Delay between the first add and the flush.
   * @param {(users: object[]) => void} options.onFlush Receives the non-empty batch.
   * @param {(fn: () => void, ms: number) => unknown} [options.setTimer=setTimeout]
   * @param {(handle: unknown) => void} [options.clearTimer=clearTimeout]
   */
  constructor({ windowMs = 50, onFlush, setTimer = setTimeout, clearTimer = clearTimeout } = {}) {
    this.windowMs = windowMs;
    this.onFlush = onFlush;
    this.setTimer = setTimer;
    this.clearTimer = clearTimer;
    /** @type {object[]} */
    this.pending = [];
    /** @type {unknown} handle of the scheduled flush, or null when none is scheduled */
    this.timer = null;
  }

  /**
   * Queues one road-user state. Schedules a flush if none is pending.
   * @param {object} user RoadUserState
   */
  add(user) {
    this.pending.push(user);
    if (this.timer === null) {
      this.timer = this.setTimer(() => {
        this.timer = null;
        this.flush();
      }, this.windowMs);
    }
  }

  /**
   * Cancels any scheduled flush, takes the pending batch and emits it if non-empty.
   */
  flush() {
    if (this.timer !== null) {
      this.clearTimer(this.timer);
      this.timer = null;
    }
    const batch = this.pending;
    this.pending = [];
    if (batch.length > 0) {
      this.onFlush(batch);
    }
  }

  /**
   * Flushes immediately. Used on shutdown so no queued update is lost.
   */
  flushNow() {
    this.flush();
  }
}
