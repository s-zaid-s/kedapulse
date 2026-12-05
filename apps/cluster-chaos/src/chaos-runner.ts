import { createOfflineKedaPulseClient } from '@kedapulse/client';
import { countFlapOscillations } from '@kedapulse/cluster-sim';
import { verifyReconcileInvariants } from '@kedapulse/reconcile-engine';
import { InMemoryClusterStore, ManualClock, OfflineNetworkGuard } from '@kedapulse/storage-offline';

export interface ChaosReplayReport {
  readonly seed: number;
  readonly ticksExecuted: number;
  readonly peakQueueDepth: number;
  readonly finalQueueDepth: number;
  readonly fallbackActivations: number;
  readonly flapOscillations: number;
  readonly scaledBackToZero: boolean;
  readonly invariantViolationCount: number;
  readonly boundsNeverViolated: boolean;
}

function createMulberry32(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state += 0x6d2b79f5;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t ^= t + Math.imul(t ^ (t >>> 7), 61 | t);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export async function runDeterministicTrafficChaos(
  seed = 20261204,
  totalTicks = 80
): Promise<ChaosReplayReport> {
  const guard = new OfflineNetworkGuard();
  guard.install();
  try {
    const rng = createMulberry32(seed);
    const clock = new ManualClock('2026-12-04T08:00:00.000Z');
    const store = new InMemoryClusterStore();
    const client = createOfflineKedaPulseClient({ clock, store });

    const workload = await client.createWorkload({
      namespace: 'events',
      name: 'telemetry-ingestor',
      initialReplicas: 0,
      startupSeconds: 15,
      terminationGraceSeconds: 10,
      throughputPerPodPerSecond: 12,
    });
    if (!workload.ok) throw workload.error;

    const queue = await client.registerMetricSource({
      name: 'telemetry-queue',
      type: 'QUEUE_DEPTH',
      initialValue: 0,
    });
    if (!queue.ok) throw queue.error;

    const scaledObject = await client.createScaledObject({
      namespace: 'events',
      name: 'telemetry-keda',
      workloadId: workload.value.id,
      pollingIntervalSeconds: 15,
      cooldownPeriodSeconds: 90,
      minReplicaCount: 0,
      maxReplicaCount: 12,
      triggers: [{
        name: 'telemetry-q',
        type: 'QUEUE_DEPTH',
        sourceId: queue.value.id,
        targetValue: 80,
        activationThreshold: 10,
      }],
      behavior: {
        scaleUpStabilizationSeconds: 0,
        scaleDownStabilizationSeconds: 60,
        maxScaleUpStep: 4,
        maxScaleDownStep: 2,
        tolerance: 0.1,
      },
      fallback: {
        failureThreshold: 2,
        replicas: 3,
      },
    });
    if (!scaledObject.ok) throw scaledObject.error;

    let peakQueueDepth = 0;
    const stepSeconds = 15;

    for (let tick = 0; tick < totalTicks; tick++) {
      clock.advanceSeconds(stepSeconds);
      const currentSrc = await store.repositories.metricSources.findById(queue.value.id);
      const currentVal = currentSrc?.value ?? 0;

      const isBrokerOutage = tick >= 22 && tick <= 24;
      const isBurstPhase = tick >= 4 && tick <= 35;
      const incoming = isBurstPhase ? Math.floor(rng() * 650) + 150 : 0;
      const nextDepth = currentVal + incoming;
      if (nextDepth > peakQueueDepth) peakQueueDepth = nextDepth;

      await client.updateMetricSource(
        queue.value.id,
        nextDepth,
        !isBrokerOutage,
        isBrokerOutage ? 'Simulated broker partition' : undefined
      );
      await client.advanceClusterTick(stepSeconds);
    }

    const decisions = await client.listReconcileDecisions(scaledObject.value.id);
    const finalSrc = await store.repositories.metricSources.findById(queue.value.id);
    const lastDecision = decisions[decisions.length - 1];
    const violations = verifyReconcileInvariants(scaledObject.value, decisions);

    return {
      seed,
      ticksExecuted: totalTicks,
      peakQueueDepth,
      finalQueueDepth: finalSrc?.value ?? 0,
      fallbackActivations: decisions.filter((d) => d.fallbackActive).length,
      flapOscillations: countFlapOscillations(decisions),
      scaledBackToZero: (lastDecision?.finalReplicas ?? -1) === 0,
      invariantViolationCount: violations.length,
      boundsNeverViolated: decisions.every((d) => d.finalReplicas >= 0 && d.finalReplicas <= 12),
    };
  } finally {
    guard.uninstall();
  }
}
