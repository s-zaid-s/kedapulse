import type { MetricSourceState, ScalerTriggerSpec, TriggerEvaluation } from '@kedapulse/core';
import type { IMetricScaler, ScalerContext } from '@kedapulse/ports';

function unhealthyEvaluation(trigger: ScalerTriggerSpec, message: string): TriggerEvaluation {
  return {
    triggerName: trigger.name,
    sourceId: trigger.sourceId,
    rawMetricValue: 0,
    isActive: false,
    proposedReplicas: 0,
    healthy: false,
    errorMessage: message,
  };
}

function computeReplicas(metricValue: number, targetValue: number, ctx: ScalerContext): number {
  if (metricValue <= 0) return 0;
  if (ctx.formula === 'RATIO' && ctx.currentReplicas > 0) {
    return Math.ceil(ctx.currentReplicas * (metricValue / targetValue));
  }
  return Math.ceil(metricValue / targetValue);
}

export class KafkaLagScaler implements IMetricScaler {
  readonly type = 'KAFKA_LAG' as const;

  evaluate(trigger: ScalerTriggerSpec, source: MetricSourceState | null, ctx: ScalerContext): TriggerEvaluation {
    if (!source || !source.healthy) {
      return unhealthyEvaluation(trigger, source?.errorMessage ?? 'Kafka broker unreachable.');
    }
    const lag = Math.max(0, source.value);
    const threshold = trigger.activationThreshold ?? 0;
    const isActive = lag > threshold;
    let proposed = isActive ? computeReplicas(lag, trigger.targetValue, ctx) : 0;
    const maxPartitions = trigger.partitionLimit ?? source.partitions;
    if (maxPartitions !== undefined && maxPartitions > 0) {
      proposed = Math.min(proposed, maxPartitions);
    }
    return {
      triggerName: trigger.name,
      sourceId: trigger.sourceId,
      rawMetricValue: lag,
      isActive,
      proposedReplicas: proposed,
      healthy: true,
    };
  }
}

export class QueueDepthScaler implements IMetricScaler {
  readonly type = 'QUEUE_DEPTH' as const;

  evaluate(trigger: ScalerTriggerSpec, source: MetricSourceState | null, ctx: ScalerContext): TriggerEvaluation {
    if (!source || !source.healthy) {
      return unhealthyEvaluation(trigger, source?.errorMessage ?? 'Queue broker unreachable.');
    }
    const depth = Math.max(0, source.value);
    const threshold = trigger.activationThreshold ?? 0;
    const isActive = depth > threshold;
    return {
      triggerName: trigger.name,
      sourceId: trigger.sourceId,
      rawMetricValue: depth,
      isActive,
      proposedReplicas: isActive ? computeReplicas(depth, trigger.targetValue, ctx) : 0,
      healthy: true,
    };
  }
}

export class CronScheduleScaler implements IMetricScaler {
  readonly type = 'CRON' as const;

  evaluate(trigger: ScalerTriggerSpec, _source: MetricSourceState | null, ctx: ScalerContext): TriggerEvaluation {
    const start = trigger.cronStartHour ?? 0;
    const end = trigger.cronEndHour ?? 24;
    const hour = new Date(Date.parse(ctx.now)).getUTCHours();
    const inWindow = start <= end
      ? hour >= start && hour < end
      : hour >= start || hour < end;
    const desired = inWindow ? Math.max(1, trigger.cronDesiredReplicas ?? Math.ceil(trigger.targetValue)) : 0;
    return {
      triggerName: trigger.name,
      sourceId: trigger.sourceId,
      rawMetricValue: inWindow ? 1 : 0,
      isActive: inWindow,
      proposedReplicas: desired,
      healthy: true,
    };
  }
}

export class PrometheusMetricScaler implements IMetricScaler {
  readonly type = 'PROMETHEUS' as const;

  evaluate(trigger: ScalerTriggerSpec, source: MetricSourceState | null, ctx: ScalerContext): TriggerEvaluation {
    if (!source || !source.healthy) {
      return unhealthyEvaluation(trigger, source?.errorMessage ?? 'Prometheus query endpoint failed.');
    }
    const val = Math.max(0, source.value);
    const threshold = trigger.activationThreshold ?? 0;
    const isActive = val > threshold;
    return {
      triggerName: trigger.name,
      sourceId: trigger.sourceId,
      rawMetricValue: val,
      isActive,
      proposedReplicas: isActive ? computeReplicas(val, trigger.targetValue, ctx) : 0,
      healthy: true,
    };
  }
}
