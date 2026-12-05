import type { ScaledObject, ScalingDecision } from '@kedapulse/core';

export interface InvariantViolation {
  readonly reconcileId: string;
  readonly invariant: string;
  readonly detail: string;
}

export function verifyReconcileInvariants(
  spec: ScaledObject,
  decisions: readonly ScalingDecision[]
): readonly InvariantViolation[] {
  const violations: InvariantViolation[] = [];
  let prevReplicas: number | null = null;

  for (const decision of decisions) {
    if (decision.finalReplicas < 0 || decision.finalReplicas > spec.maxReplicaCount) {
      violations.push({
        reconcileId: decision.id,
        invariant: 'REPLICA_BOUNDS',
        detail: `finalReplicas (${decision.finalReplicas}) exceeded [0, ${spec.maxReplicaCount}].`,
      });
    }

    if (decision.active && decision.finalReplicas < Math.max(1, spec.minReplicaCount)) {
      violations.push({
        reconcileId: decision.id,
        invariant: 'ACTIVE_MIN_FLOOR',
        detail: `Active trigger scaled to ${decision.finalReplicas} below min floor ${Math.max(1, spec.minReplicaCount)}.`,
      });
    }

    if (decision.cooldownHolding && decision.finalReplicas < decision.previousReplicas) {
      violations.push({
        reconcileId: decision.id,
        invariant: 'COOLDOWN_HOLD',
        detail: `Scaled down from ${decision.previousReplicas} to ${decision.finalReplicas} while cooldown was active.`,
      });
    }

    if (decision.fallbackActive && spec.fallback && decision.finalReplicas !== spec.fallback.replicas) {
      violations.push({
        reconcileId: decision.id,
        invariant: 'FALLBACK_EXACT_REPLICAS',
        detail: `Fallback active expected ${spec.fallback.replicas} replicas, got ${decision.finalReplicas}.`,
      });
    }

    if (prevReplicas !== null && decision.previousReplicas !== prevReplicas) {
      violations.push({
        reconcileId: decision.id,
        invariant: 'CONTINUOUS_STATE_TRANSITION',
        detail: `Decision previousReplicas (${decision.previousReplicas}) did not match prior finalReplicas (${prevReplicas}).`,
      });
    }
    prevReplicas = decision.finalReplicas;
  }

  return violations;
}
