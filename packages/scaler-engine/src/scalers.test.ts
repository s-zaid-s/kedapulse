import { describe, expect, it } from 'vitest';
import type { IsoTimestamp, MetricSourceId, MetricSourceState, ScalerTriggerSpec } from '@kedapulse/core';
import { aggregateTriggerProposals } from './registry.js';
import { CronScheduleScaler, KafkaLagScaler, QueueDepthScaler } from './scalers.js';

describe('KEDA Metric Scalers', () => {
  const now = '2026-12-04T14:00:00.000Z' as IsoTimestamp;

  it('caps Kafka consumer replicas by topic partition count', () => {
    const scaler = new KafkaLagScaler();
    const trigger: ScalerTriggerSpec = {
      name: 'orders-kafka',
      type: 'KAFKA_LAG',
      sourceId: 'src_1' as MetricSourceId,
      targetValue: 100,
      activationThreshold: 20,
      partitionLimit: 6,
    };
    const source: MetricSourceState = {
      id: 'src_1' as MetricSourceId,
      name: 'orders',
      type: 'KAFKA_LAG',
      value: 1500,
      partitions: 6,
      healthy: true,
      updatedAt: now,
    };

    const result = scaler.evaluate(trigger, source, { now, currentReplicas: 1, formula: 'AVERAGE_VALUE' });
    expect(result.isActive).toBe(true);
    expect(result.proposedReplicas).toBe(6);
  });

  it('evaluates overnight cron windows and aggregates triggers cleanly', () => {
    const cron = new CronScheduleScaler();
    const queue = new QueueDepthScaler();
    const cronEval = cron.evaluate(
      { name: 'night-shift', type: 'CRON', sourceId: 's_c' as MetricSourceId, targetValue: 1, cronStartHour: 22, cronEndHour: 6, cronDesiredReplicas: 4 },
      null,
      { now: '2026-12-04T23:30:00.000Z' as IsoTimestamp, currentReplicas: 0, formula: 'AVERAGE_VALUE' }
    );
    const queueEval = queue.evaluate(
      { name: 'jobs-q', type: 'QUEUE_DEPTH', sourceId: 's_q' as MetricSourceId, targetValue: 10, activationThreshold: 5 },
      { id: 's_q' as MetricSourceId, name: 'jobs', type: 'QUEUE_DEPTH', value: 25, healthy: true, updatedAt: now },
      { now, currentReplicas: 1, formula: 'AVERAGE_VALUE' }
    );

    expect(cronEval.proposedReplicas).toBe(4);
    expect(queueEval.proposedReplicas).toBe(3);
    expect(aggregateTriggerProposals([cronEval, queueEval], 'MAX').desired).toBe(4);
    expect(aggregateTriggerProposals([cronEval, queueEval], 'SUM').desired).toBe(7);
  });
});
