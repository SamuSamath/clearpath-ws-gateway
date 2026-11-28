/**
 * FILE: test/batcher.test.js
 * PURPOSE: Verify RoadUserBatcher micro-batching windows using node:test fake timers: ordered flush of a
 * window, no empty flushes, and a fresh timer for each new window.
 * CONNECTS TO: src/messaging/RoadUserBatcher.js
 */
import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import { RoadUserBatcher } from '../src/messaging/RoadUserBatcher.js';

/** Builds a batcher with a 50 ms window that records every onFlush call. */
function makeBatcher() {
  const flushes = [];
  const batcher = new RoadUserBatcher({
    windowMs: 50,
    onFlush: (users) => flushes.push(users),
  });
  return { batcher, flushes };
}

describe('RoadUserBatcher', () => {
  beforeEach(() => {
    mock.timers.enable({ apis: ['setTimeout'] });
  });

  afterEach(() => {
    mock.timers.reset();
  });

  it('flushes once with all pending users in order when the window timer fires', () => {
    const { batcher, flushes } = makeBatcher();
    const a = { user_id: 'U-1' };
    const b = { user_id: 'U-2' };
    const c = { user_id: 'U-3' };
    batcher.add(a);
    batcher.add(b);
    batcher.add(c);
    assert.equal(flushes.length, 0, 'nothing flushed before the window elapses');

    mock.timers.tick(50);
    assert.equal(flushes.length, 1);
    assert.deepEqual(flushes[0], [a, b, c]);
  });

  it('does not call onFlush from flushNow when nothing is pending', () => {
    const { batcher, flushes } = makeBatcher();
    batcher.flushNow();
    assert.equal(flushes.length, 0);
  });

  it('flushNow sends pending users immediately and cancels the scheduled timer', () => {
    const { batcher, flushes } = makeBatcher();
    const a = { user_id: 'U-1' };
    batcher.add(a);
    batcher.flushNow();
    assert.deepEqual(flushes, [[a]]);

    mock.timers.tick(100);
    assert.equal(flushes.length, 1, 'the cancelled timer must not fire a second flush');
  });

  it('starts a new timer for a second window after a flush', () => {
    const { batcher, flushes } = makeBatcher();
    const a = { user_id: 'U-1' };
    const b = { user_id: 'U-2' };

    batcher.add(a);
    mock.timers.tick(50);
    assert.deepEqual(flushes, [[a]]);

    batcher.add(b);
    mock.timers.tick(49);
    assert.equal(flushes.length, 1, 'second window must not fire early');

    mock.timers.tick(1);
    assert.equal(flushes.length, 2);
    assert.deepEqual(flushes[1], [b]);
  });
});
