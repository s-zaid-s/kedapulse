import type { MetricAggregation, ScalerType, TriggerEvaluation } from '@kedapulse/core';
import type { IMetricScaler, IScalerRegistry } from '@kedapulse/ports';
import {
  CronScheduleScaler, KafkaLagScaler, PrometheusMetricScaler, QueueDepthScaler,
} from './scalers.js';

export class DefaultScalerRegistry implements IScalerRegistry {
  private readonly scalers = new Map<ScalerType, IMetricScaler>();

  constructor(initial: readonly IMetricScaler[] = []) {
    for (const scaler of initial) {
      this.register(scaler);
    }
  }

  register(scaler: IMetricScaler): void {
    this.scalers.set(scaler.type, scaler);
  }

  get(type: ScalerType): IMetricScaler | null {
    return this.scalers.get(type) ?? null;
  }
}

export function createDefaultScalerRegistry(): IScalerRegistry {
  return new DefaultScalerRegistry([
    new KafkaLagScaler(),
    new QueueDepthScaler(),
    new CronScheduleScaler(),
    new PrometheusMetricScaler(),
  ]);
}

export function aggregateTriggerProposals(
  evaluations: readonly TriggerEvaluation[],
  mode: MetricAggregation
): { readonly active: boolean; readonly desired: number; readonly anyError: boolean } {
  const healthy = evaluations.filter((e) => e.healthy);
  const anyError = healthy.length < evaluations.length;
  const activeEvals = healthy.filter((e) => e.isActive);
  if (activeEvals.length === 0) {
    return { active: false, desired: 0, anyError };
  }

  if (mode === 'SUM') {
    const sum = activeEvals.reduce((acc, e) => acc + e.proposedReplicas, 0);
    return { active: true, desired: sum, anyError };
  }
  if (mode === 'AVG') {
    const total = activeEvals.reduce((acc, e) => acc + e.proposedReplicas, 0);
    return { active: true, desired: Math.ceil(total / activeEvals.length), anyError };
  }

  let best = 0;
  for (const e of activeEvals) {
    if (e.proposedReplicas > best) best = e.proposedReplicas;
  }
  return { active: true, desired: best, anyError };
}
