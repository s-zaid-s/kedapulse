import type {
  HpaBehaviorPolicy, IsoTimestamp, ReplicaHistorySample, ScaledJob, ScaledObject,
  ScalingDecision, TriggerEvaluation,
} from '@kedapulse/core';
import type { IReconcileEngine, ReconcileInput, ReconcileOutput } from '@kedapulse/ports';
import { aggregateTriggerProposals } from '@kedapulse/scaler-engine';

export const DEFAULT_HPA_BEHAVIOR: HpaBehaviorPolicy = {
  scaleUpStabilizationSeconds: 0,
  scaleDownStabilizationSeconds: 300,
  maxScaleUpStep: 10,
  maxScaleDownStep: 5,
  tolerance: 0.1,
};

function clamp(value: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, value));
}

function pruneHistory(
  history: readonly ReplicaHistorySample[],
  nowMs: number,
  maxWindowSeconds: number
): readonly ReplicaHistorySample[] {
  const cutoff = nowMs - Math.max(60, maxWindowSeconds) * 1000;
  return history.filter((sample) => Date.parse(sample.timestamp) >= cutoff);
}

function applyStabilization(
  rawDesired: number,
  current: number,
  history: readonly ReplicaHistorySample[],
  behavior: HpaBehaviorPolicy,
  nowMs: number
): number {
  if (rawDesired === current) return current;

  if (rawDesired < current && behavior.scaleDownStabilizationSeconds > 0) {
    const windowStart = nowMs - behavior.scaleDownStabilizationSeconds * 1000;
    let highest = rawDesired;
    for (const sample of history) {
      if (Date.parse(sample.timestamp) >= windowStart && sample.desiredReplicas > highest) {
        highest = sample.desiredReplicas;
      }
    }
    return highest;
  }

  if (rawDesired > current && behavior.scaleUpStabilizationSeconds > 0) {
    const windowStart = nowMs - behavior.scaleUpStabilizationSeconds * 1000;
    let lowest = rawDesired;
    for (const sample of history) {
      if (Date.parse(sample.timestamp) >= windowStart && sample.desiredReplicas < lowest) {
        lowest = sample.desiredReplicas;
      }
    }
    return lowest;
  }

  return rawDesired;
}

function applyStepRateLimits(
  stabilized: number,
  current: number,
  behavior: HpaBehaviorPolicy
): number {
  if (current > 0 && stabilized > 0) {
    const ratioDiff = Math.abs(stabilized - current) / current;
    if (ratioDiff <= behavior.tolerance) return current;
  }

  if (stabilized > current) {
    return Math.min(stabilized, current + behavior.maxScaleUpStep);
  }
  if (stabilized < current) {
    return Math.max(stabilized, current - behavior.maxScaleDownStep);
  }
  return stabilized;
}

export class KedaReconcileEngine implements IReconcileEngine {
  reconcile(input: ReconcileInput): ReconcileOutput {
    const { scaledObject: spec, workload, evaluations, now, reconcileId } = input;
    const prev = workload.desiredReplicas;
    const nowMs = Date.parse(now);

    if (spec.paused) {
      const target = spec.pausedReplicas !== undefined
        ? clamp(spec.pausedReplicas, 0, spec.maxReplicaCount)
        : prev;
      return this.finish(spec, workload.id, prev, target, target, target, false, false, false, 'PAUSED_BY_ANNOTATION', evaluations, now, reconcileId, spec.consecutiveErrors, spec.lastActiveAt, spec.recommendationHistory);
    }

    const aggregated = aggregateTriggerProposals(evaluations, spec.aggregation);
    const allFailed = evaluations.length > 0 && evaluations.every((e) => !e.healthy);
    const nextErrors = allFailed ? spec.consecutiveErrors + 1 : 0;

    if (allFailed && spec.fallback && nextErrors >= spec.fallback.failureThreshold) {
      const fb = clamp(spec.fallback.replicas, 0, spec.maxReplicaCount);
      return this.finish(spec, workload.id, prev, fb, fb, fb, false, true, false, 'FALLBACK_POLICY_ACTIVE', evaluations, now, reconcileId, nextErrors, spec.lastActiveAt, spec.recommendationHistory);
    }

    if (allFailed) {
      return this.finish(spec, workload.id, prev, prev, prev, prev, false, false, false, 'SCALER_ERROR_HOLD_CURRENT', evaluations, now, reconcileId, nextErrors, spec.lastActiveAt, spec.recommendationHistory);
    }

    if (aggregated.active) {
      const boundedRaw = clamp(aggregated.desired, Math.max(1, spec.minReplicaCount), spec.maxReplicaCount);
      const maxWin = Math.max(spec.behavior.scaleUpStabilizationSeconds, spec.behavior.scaleDownStabilizationSeconds);
      const nextHistory = [
        ...pruneHistory(spec.recommendationHistory, nowMs, maxWin),
        { timestamp: now, desiredReplicas: boundedRaw },
      ];
      const stabilized = applyStabilization(boundedRaw, prev, nextHistory, spec.behavior, nowMs);
      const stepped = clamp(
        applyStepRateLimits(stabilized, prev, spec.behavior),
        Math.max(1, spec.minReplicaCount),
        spec.maxReplicaCount
      );
      const reason = stepped > prev ? 'SCALE_UP_ACTIVE_TRIGGER' : stepped < prev ? 'SCALE_DOWN_ACTIVE_TRIGGER' : 'STEADY_ACTIVE';
      return this.finish(spec, workload.id, prev, boundedRaw, stabilized, stepped, true, false, false, reason, evaluations, now, reconcileId, nextErrors, now, nextHistory);
    }

    const idleTarget = spec.idleReplicaCount ?? spec.minReplicaCount;
    const lastActiveMs = spec.lastActiveAt ? Date.parse(spec.lastActiveAt) : 0;
    const elapsedSeconds = lastActiveMs > 0 ? (nowMs - lastActiveMs) / 1000 : spec.cooldownPeriodSeconds;
    const cooldownHolding = prev > idleTarget && elapsedSeconds < spec.cooldownPeriodSeconds;

    if (cooldownHolding) {
      return this.finish(spec, workload.id, prev, idleTarget, prev, prev, false, false, true, 'COOLDOWN_PERIOD_HOLDING', evaluations, now, reconcileId, nextErrors, spec.lastActiveAt, spec.recommendationHistory);
    }

    const finalTarget = clamp(idleTarget, 0, spec.maxReplicaCount);
    const reason = finalTarget === 0 && prev > 0 ? 'SCALE_TO_ZERO_IDLE' : finalTarget < prev ? 'SCALE_TO_IDLE_FLOOR' : 'IDLE_STEADY';
    return this.finish(spec, workload.id, prev, finalTarget, finalTarget, finalTarget, false, false, false, reason, evaluations, now, reconcileId, nextErrors, spec.lastActiveAt, []);
  }

  private finish(
    spec: ScaledObject,
    workloadId: ReconcileInput['workload']['id'],
    previousReplicas: number,
    rawDesiredReplicas: number,
    stabilizedReplicas: number,
    finalReplicas: number,
    active: boolean,
    fallbackActive: boolean,
    cooldownHolding: boolean,
    reason: string,
    triggerEvaluations: readonly TriggerEvaluation[],
    now: IsoTimestamp,
    reconcileId: ReconcileInput['reconcileId'],
    consecutiveErrors: number,
    lastActiveAt: IsoTimestamp | undefined,
    recommendationHistory: readonly ReplicaHistorySample[]
  ): ReconcileOutput {
    const decision: ScalingDecision = {
      id: reconcileId,
      scaledObjectId: spec.id,
      workloadId,
      previousReplicas,
      rawDesiredReplicas,
      stabilizedReplicas,
      finalReplicas,
      active,
      fallbackActive,
      cooldownHolding,
      reason,
      triggerEvaluations,
      decidedAt: now,
    };

    const updatedScaledObject: ScaledObject = {
      ...spec,
      consecutiveErrors,
      ...(lastActiveAt ? { lastActiveAt } : {}),
      recommendationHistory,
      updatedAt: now,
    };

    return { decision, updatedScaledObject };
  }
}

export function computeScaledJobSpawnCount(
  spec: ScaledJob,
  evaluations: readonly TriggerEvaluation[],
  activeJobs: number,
  pendingJobs: number
): number {
  if (spec.paused) return 0;
  const aggregated = aggregateTriggerProposals(evaluations, 'MAX');
  if (!aggregated.active) return 0;

  const totalCapacityRemaining = Math.max(0, spec.maxReplicaCount - activeJobs);
  const pendingRoom = Math.max(0, spec.pendingJobLimit - pendingJobs);

  let needed = aggregated.desired;
  if (spec.strategy === 'ACCURATE') {
    needed = Math.max(0, aggregated.desired - activeJobs);
  } else if (spec.strategy === 'EAGER') {
    needed = aggregated.desired;
  } else {
    needed = Math.max(0, aggregated.desired - pendingJobs);
  }

  return Math.min(needed, totalCapacityRemaining, pendingRoom);
}
