import { describe, expect, it } from 'vitest';
import { createOfflineKedaPulseClient, KedaPulseHttpClient, type HttpResponse } from '@kedapulse/client';
import { ManualClock, OfflineNetworkGuard } from '@kedapulse/storage-offline';
import { createKedaPulseRouter } from './router.js';

describe('KedaPulse Control Plane API (In-Process Offline)', () => {
  it('scales a Kafka workload from zero, drains lag across ticks, pauses cleanly, and spawns ScaledJobs', async () => {
    const guard = new OfflineNetworkGuard();
    guard.install();
    try {
      const clock = new ManualClock('2026-12-04T12:00:00.000Z');
      const router = createKedaPulseRouter(createOfflineKedaPulseClient({ clock }));
      const client = new KedaPulseHttpClient({
        request: async <T>(method: 'GET' | 'POST', path: string, body?: unknown) =>
          (await router({ method, url: path, body })) as HttpResponse<T>,
      });

      const auth = await client.registerTriggerAuth('checkout', 'kafka-sasl', ['username', 'password']);
      expect(auth.ok).toBe(true);
      if (!auth.ok) return;

      const wl = await client.createWorkload({
        namespace: 'checkout',
        name: 'order-consumer',
        initialReplicas: 0,
        startupSeconds: 15,
        terminationGraceSeconds: 5,
        throughputPerPodPerSecond: 10,
      });
      expect(wl.ok).toBe(true);
      if (!wl.ok) return;

      const src = await client.registerMetricSource({
        name: 'orders-topic',
        type: 'KAFKA_LAG',
        initialValue: 400,
        partitions: 6,
      });
      expect(src.ok).toBe(true);
      if (!src.ok) return;

      const so = await client.createScaledObject({
        namespace: 'checkout',
        name: 'order-consumer-keda',
        workloadId: wl.value.id,
        pollingIntervalSeconds: 15,
        cooldownPeriodSeconds: 60,
        minReplicaCount: 0,
        maxReplicaCount: 10,
        triggers: [{
          name: 'orders-lag',
          type: 'KAFKA_LAG',
          sourceId: src.value.id,
          targetValue: 100,
          activationThreshold: 10,
          authRefId: auth.value.id,
        }],
      });
      expect(so.ok).toBe(true);
      if (!so.ok) return;

      const firstTick = await client.advanceClusterTick(15);
      expect(firstTick.reconciledObjects).toBe(1);

      const decisions = await client.listReconcileDecisions(so.value.id);
      expect(decisions[0]?.finalReplicas).toBe(4);

      clock.advanceSeconds(20);
      const secondTick = await client.advanceClusterTick(20);
      expect(secondTick.totalReadyReplicas).toBe(4);

      await client.setScaledObjectPaused(so.value.id, true, 2);
      const pausedDecision = await client.reconcileScaledObject(so.value.id);
      expect(pausedDecision.ok).toBe(true);
      if (pausedDecision.ok) expect(pausedDecision.value.finalReplicas).toBe(2);

      const batchQueue = await client.registerMetricSource({
        name: 'pdf-invoices',
        type: 'QUEUE_DEPTH',
        initialValue: 25,
      });
      expect(batchQueue.ok).toBe(true);
      if (!batchQueue.ok) return;

      const sj = await client.createScaledJob({
        namespace: 'checkout',
        name: 'invoice-worker',
        maxReplicaCount: 5,
        pendingJobLimit: 3,
        triggers: [{ name: 'invoice-q', type: 'QUEUE_DEPTH', sourceId: batchQueue.value.id, targetValue: 5 }],
      });
      expect(sj.ok).toBe(true);
      if (!sj.ok) return;

      const spawned = await client.reconcileScaledJob(sj.value.id);
      expect(spawned.ok).toBe(true);
      if (spawned.ok) expect(spawned.value).toHaveLength(3);
    } finally {
      guard.uninstall();
    }
  });
});
