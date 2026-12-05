import { describe, expect, it } from 'vitest';
import type { IsoTimestamp, Namespace, ScalableWorkload, WorkloadId } from '@kedapulse/core';
import { drainQueueByReadyPods, syncWorkloadPods } from './pod-lifecycle.js';

describe('Pod Lifecycle Simulator', () => {
  it('transitions pods from PENDING to RUNNING after startupSeconds and drains messages', () => {
    let seq = 0;
    const ids = { nextId: (p: string) => `${p}_${++seq}` };
    const t0 = '2026-12-04T10:00:00.000Z' as IsoTimestamp;
    const t1 = '2026-12-04T10:00:15.000Z' as IsoTimestamp;

    const wl: ScalableWorkload = {
      id: 'wl_1' as WorkloadId,
      namespace: 'default' as Namespace,
      name: 'consumer',
      desiredReplicas: 2,
      currentReplicas: 0,
      readyReplicas: 0,
      startupSeconds: 10,
      terminationGraceSeconds: 5,
      throughputPerPodPerSecond: 15,
      pods: [],
      updatedAt: t0,
    };

    const booted = syncWorkloadPods(wl, t0, ids);
    expect(booted.currentReplicas).toBe(2);
    expect(booted.readyReplicas).toBe(0);

    const ready = syncWorkloadPods(booted, t1, ids);
    expect(ready.readyReplicas).toBe(2);

    const drained = drainQueueByReadyPods(500, ready.readyReplicas, ready.throughputPerPodPerSecond, 10);
    expect(drained.processed).toBe(300);
    expect(drained.remainingDepth).toBe(200);
  });
});
