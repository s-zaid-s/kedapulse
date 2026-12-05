import type { Namespace } from './primitives.js';
import type { FallbackPolicy, HpaBehaviorPolicy, ScalerTriggerSpec } from './entities.js';
import { DomainError, err, ok, type Result } from './result.js';

const K8S_NAME_REGEX = /^[a-z0-9]([-a-z0-9]*[a-z0-9])?$/;

export function parseK8sName(raw: string, fieldName: string): Result<string> {
  const value = raw.trim().toLowerCase();
  if (!value || value.length > 63 || !K8S_NAME_REGEX.test(value)) {
    return err(new DomainError('VALIDATION_ERROR', `${fieldName} must be a valid DNS-1123 label.`));
  }
  return ok(value);
}

export function parseNamespace(raw: string): Result<Namespace> {
  const res = parseK8sName(raw, 'Namespace');
  return res.ok ? ok(res.value as Namespace) : res;
}

export function validateReplicaBounds(params: {
  readonly idleReplicaCount?: number;
  readonly minReplicaCount: number;
  readonly maxReplicaCount: number;
}): Result<void> {
  if (!Number.isInteger(params.minReplicaCount) || params.minReplicaCount < 0) {
    return err(new DomainError('VALIDATION_ERROR', 'minReplicaCount must be a non-negative integer.'));
  }
  if (!Number.isInteger(params.maxReplicaCount) || params.maxReplicaCount < 1) {
    return err(new DomainError('VALIDATION_ERROR', 'maxReplicaCount must be at least 1.'));
  }
  if (params.minReplicaCount > params.maxReplicaCount) {
    return err(new DomainError('VALIDATION_ERROR', 'minReplicaCount cannot exceed maxReplicaCount.'));
  }
  if (params.idleReplicaCount !== undefined) {
    if (!Number.isInteger(params.idleReplicaCount) || params.idleReplicaCount < 0) {
      return err(new DomainError('VALIDATION_ERROR', 'idleReplicaCount must be a non-negative integer.'));
    }
    if (params.idleReplicaCount >= params.minReplicaCount && params.minReplicaCount > 0) {
      return err(new DomainError('VALIDATION_ERROR', 'idleReplicaCount must be strictly less than minReplicaCount.'));
    }
  }
  return ok(undefined);
}

export function validateTriggers(triggers: readonly ScalerTriggerSpec[]): Result<void> {
  if (triggers.length === 0) {
    return err(new DomainError('VALIDATION_ERROR', 'At least one KEDA scaler trigger is required.'));
  }
  for (const trigger of triggers) {
    if (!Number.isFinite(trigger.targetValue) || trigger.targetValue <= 0) {
      return err(new DomainError('VALIDATION_ERROR', `Trigger "${trigger.name}" targetValue must be positive.`));
    }
    if (trigger.activationThreshold !== undefined && trigger.activationThreshold < 0) {
      return err(new DomainError('VALIDATION_ERROR', `Trigger "${trigger.name}" activationThreshold cannot be negative.`));
    }
  }
  return ok(undefined);
}

export function validateHpaBehavior(behavior?: HpaBehaviorPolicy): Result<void> {
  if (!behavior) return ok(undefined);
  if (behavior.scaleUpStabilizationSeconds < 0 || behavior.scaleDownStabilizationSeconds < 0) {
    return err(new DomainError('VALIDATION_ERROR', 'Stabilization windows must be non-negative.'));
  }
  if (behavior.maxScaleUpStep <= 0 || behavior.maxScaleDownStep <= 0) {
    return err(new DomainError('VALIDATION_ERROR', 'Scale step caps must be strictly positive.'));
  }
  if (behavior.tolerance < 0 || behavior.tolerance >= 1) {
    return err(new DomainError('VALIDATION_ERROR', 'HPA tolerance must be within [0, 1).'));
  }
  return ok(undefined);
}

export function validateFallback(fallback: FallbackPolicy | undefined, maxReplicas: number): Result<void> {
  if (!fallback) return ok(undefined);
  if (fallback.failureThreshold < 1) {
    return err(new DomainError('VALIDATION_ERROR', 'Fallback failureThreshold must be at least 1.'));
  }
  if (fallback.replicas < 0 || fallback.replicas > maxReplicas) {
    return err(new DomainError('VALIDATION_ERROR', 'Fallback replicas must lie within [0, maxReplicaCount].'));
  }
  return ok(undefined);
}
