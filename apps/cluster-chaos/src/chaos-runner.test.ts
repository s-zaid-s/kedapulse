import { describe, expect, it } from 'vitest';
import { runDeterministicTrafficChaos } from './chaos-runner.js';

describe('KedaPulse Deterministic Traffic Chaos Replay', () => {
  it('replays identically across runs, activates fallback on broker outage, and returns cleanly to zero', async () => {
    const runA = await runDeterministicTrafficChaos(1337, 80);
    const runB = await runDeterministicTrafficChaos(1337, 80);

    expect(runA).toEqual(runB);
    expect(runA.boundsNeverViolated).toBe(true);
    expect(runA.invariantViolationCount).toBe(0);
    expect(runA.fallbackActivations).toBeGreaterThanOrEqual(2);
    expect(runA.finalQueueDepth).toBe(0);
    expect(runA.scaledBackToZero).toBe(true);
  });
});
