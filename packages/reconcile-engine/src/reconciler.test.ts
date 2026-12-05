import { describe, expect, it } from 'vitest';
import type {
  IsoTimestamp, MetricSourceId, Namespace, ReconcileId, ScalableWorkload,
  ScaledObject, ScaledObjectId, WorkloadId,
} from '@kedapulse/core';
import { DEFAULT_HPA_BEHAVIOR, KedaReconcileEngine } from './reconciler.js';

describe('KedaReconcileEngine', () => {
  const engine = new KedaReconcileEngine();
  const baseTime = '2026-12-04T10:00:00.000Z' as IsoTimestamp;

  const makeWorkload = (desiredReplicas: number): ScalableWorkload => ({
    id: 'wl_1' as WorkloadId,
    namespace: 'payments' as Namespace,
    name: 'worker',
    desiredReplicas,
    currentReplicas: desiredReplicas,
    readyReplicas: desiredReplicas,
    startupSeconds: 10,
    terminationGraceSeconds: 5,
    throughputPerPodPerSecond: 20,
    pods: [],
    updatedAt: baseTime,
  });

  const makeSpec = (overrides: Partial<ScaledObject> = {}): ScaledObject => ({
    id: 'so_1' as ScaledObjectId,
    namespace: 'payments' as Namespace,
    name: 'worker-so',
    workloadId: 'wl_1' as WorkloadId,
    pollingIntervalSeconds: 15,
    cooldownPeriodSeconds: 120,
    minReplicaCount: 0,
    maxReplicaCount: 20,
    aggregation: 'MAX',
    formula: 'AVERAGE_VALUE',
    triggers: [{ name: 'q', type: 'QUEUE_DEPTH', sourceId: 'src_1' as MetricSourceId, targetValue: 10 }],
    behavior: DEFAULT_HPA_BEHAVIOR,
    fallback: { failureThreshold: 2, replicas: 3 },
    paused: false,
    consecutiveErrors: 0,
    recommendationHistory: [],
    createdAt: baseTime,
    updatedAt: baseTime,
    ...overrides,
  });

  it('holds replicas during cooldown and scales to zero once cooldown elapses', () => {
    const spec = makeSpec({ lastActiveAt: baseTime });
    const inactiveEval = [{ triggerName: 'q', sourceId: 'src_1' as MetricSourceId, rawMetricValue: 0, isActive: false, proposedReplicas: 0, healthy: true }];

    const duringCooldown = engine.reconcile({
      scaledObject: spec,
      workload: makeWorkload(4),
      evaluations: inactiveEval,
      now: '2026-12-04T10:01:00.000Z' as IsoTimestamp,
      reconcileId: 'rec_1' as ReconcileId,
    });
    expect(duringCooldown.decision.cooldownHolding).toBe(true);
    expect(duringCooldown.decision.finalReplicas).toBe(4);

    const afterCooldown = engine.reconcile({
      scaledObject: duringCooldown.updatedScaledObject,
      workload: makeWorkload(4),
      evaluations: inactiveEval,
      now: '2026-12-04T10:02:05.000Z' as IsoTimestamp,
      reconcileId: 'rec_2' as ReconcileId,
    });
    expect(afterCooldown.decision.cooldownHolding).toBe(false);
    expect(afterCooldown.decision.finalReplicas).toBe(0);
    expect(afterCooldown.decision.reason).toBe('SCALE_TO_ZERO_IDLE');
  });

  it('activates fallback replicas after hitting failureThreshold consecutive scaler errors', () => {
    const failedEval = [{ triggerName: 'q', sourceId: 'src_1' as MetricSourceId, rawMetricValue: 0, isActive: false, proposedReplicas: 0, healthy: false, errorMessage: 'timeout' }];

    const first = engine.reconcile({
      scaledObject: makeSpec(),
      workload: makeWorkload(5),
      evaluations: failedEval,
      now: '2026-12-04T10:00:15.000Z' as IsoTimestamp,
      reconcileId: 'rec_1' as ReconcileId,
    });
    expect(first.decision.fallbackActive).toBe(false);
    expect(first.decision.finalReplicas).toBe(5);

    const second = engine.reconcile({
      scaledObject: first.updatedScaledObject,
      workload: makeWorkload(5),
      evaluations: failedEval,
      now: '2026-12-04T10:00:30.000Z' as IsoTimestamp,
      reconcileId: 'rec_2' as ReconcileId,
    });
    expect(second.decision.fallbackActive).toBe(true);
    expect(second.decision.finalReplicas).toBe(3);
  });
});
