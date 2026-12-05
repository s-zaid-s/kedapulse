import {
  DomainError, err, ok, parseK8sName, parseNamespace,
  validateFallback, validateHpaBehavior, validateReplicaBounds, validateTriggers,
  type IEventBus, type ReconcileId, type Result, type ScaledObject,
  type ScaledObjectId, type ScalingDecision, type TriggerEvaluation,
} from '@kedapulse/core';
import type {
  CreateScaledObjectInput, IClock, IIdGenerator, IReconcileEngine,
  IScalerRegistry, IUnitOfWork,
} from '@kedapulse/ports';
import { DEFAULT_HPA_BEHAVIOR } from '@kedapulse/reconcile-engine';
import { syncWorkloadPods } from '@kedapulse/cluster-sim';

export class ScaledObjectService {
  constructor(
    private readonly uow: IUnitOfWork,
    private readonly scalers: IScalerRegistry,
    private readonly reconciler: IReconcileEngine,
    private readonly clock: IClock,
    private readonly ids: IIdGenerator,
    private readonly events: IEventBus
  ) {}

  async createScaledObject(input: CreateScaledObjectInput): Promise<Result<ScaledObject>> {
    const nsRes = parseNamespace(input.namespace);
    if (!nsRes.ok) return nsRes;
    const nameRes = parseK8sName(input.name, 'ScaledObject name');
    if (!nameRes.ok) return nameRes;

    const boundsRes = validateReplicaBounds({
      ...(input.idleReplicaCount !== undefined ? { idleReplicaCount: input.idleReplicaCount } : {}),
      minReplicaCount: input.minReplicaCount,
      maxReplicaCount: input.maxReplicaCount,
    });
    if (!boundsRes.ok) return boundsRes;

    const triggerRes = validateTriggers(input.triggers);
    if (!triggerRes.ok) return triggerRes;

    const behaviorRes = validateHpaBehavior(input.behavior);
    if (!behaviorRes.ok) return behaviorRes;

    const fallbackRes = validateFallback(input.fallback, input.maxReplicaCount);
    if (!fallbackRes.ok) return fallbackRes;

    return this.uow.runInTransaction(async (repos) => {
      const workload = await repos.workloads.findById(input.workloadId);
      if (!workload) return err(new DomainError('NOT_FOUND', `Workload "${input.workloadId}" not found.`));
      if (await repos.scaledObjects.findByName(nsRes.value, nameRes.value)) {
        return err(new DomainError('CONFLICT', `ScaledObject "${nameRes.value}" already exists in "${nsRes.value}".`));
      }

      for (const trigger of input.triggers) {
        if (trigger.authRefId) {
          const auth = await repos.triggerAuths.findById(trigger.authRefId);
          if (!auth) {
            return err(new DomainError('AUTH_MISSING', `TriggerAuthentication "${trigger.authRefId}" not found.`));
          }
        }
      }

      const now = this.clock.now();
      const spec: ScaledObject = {
        id: this.ids.nextId('so') as ScaledObjectId,
        namespace: nsRes.value,
        name: nameRes.value,
        workloadId: workload.id,
        pollingIntervalSeconds: input.pollingIntervalSeconds ?? 30,
        cooldownPeriodSeconds: input.cooldownPeriodSeconds ?? 300,
        ...(input.idleReplicaCount !== undefined ? { idleReplicaCount: input.idleReplicaCount } : {}),
        minReplicaCount: input.minReplicaCount,
        maxReplicaCount: input.maxReplicaCount,
        aggregation: input.aggregation ?? 'MAX',
        formula: input.formula ?? 'AVERAGE_VALUE',
        triggers: [...input.triggers],
        behavior: input.behavior ?? DEFAULT_HPA_BEHAVIOR,
        ...(input.fallback ? { fallback: input.fallback } : {}),
        paused: false,
        consecutiveErrors: 0,
        recommendationHistory: [],
        createdAt: now,
        updatedAt: now,
      };

      await repos.scaledObjects.save(spec);
      this.events.publish({ type: 'ScaledObjectRegistered', scaledObjectId: spec.id, workloadId: workload.id, at: now });
      return ok(spec);
    });
  }

  async setPaused(
    scaledObjectId: ScaledObjectId,
    paused: boolean,
    pausedReplicas?: number
  ): Promise<Result<ScaledObject>> {
    return this.uow.runInTransaction(async (repos) => {
      const spec = await repos.scaledObjects.findById(scaledObjectId);
      if (!spec) return err(new DomainError('NOT_FOUND', `ScaledObject "${scaledObjectId}" not found.`));
      const updated: ScaledObject = {
        ...spec,
        paused,
        ...(paused && pausedReplicas !== undefined ? { pausedReplicas } : {}),
        updatedAt: this.clock.now(),
      };
      await repos.scaledObjects.save(updated);
      return ok(updated);
    });
  }

  async reconcile(scaledObjectId: ScaledObjectId): Promise<Result<ScalingDecision>> {
    return this.uow.runInTransaction(async (repos) => {
      const spec = await repos.scaledObjects.findById(scaledObjectId);
      if (!spec) return err(new DomainError('NOT_FOUND', `ScaledObject "${scaledObjectId}" not found.`));
      const workload = await repos.workloads.findById(spec.workloadId);
      if (!workload) return err(new DomainError('NOT_FOUND', `Workload "${spec.workloadId}" not found.`));

      const now = this.clock.now();
      const evaluations: TriggerEvaluation[] = [];
      for (const trigger of spec.triggers) {
        const scaler = this.scalers.get(trigger.type);
        if (!scaler) {
          evaluations.push({
            triggerName: trigger.name,
            sourceId: trigger.sourceId,
            rawMetricValue: 0,
            isActive: false,
            proposedReplicas: 0,
            healthy: false,
            errorMessage: `No scaler registered for type ${trigger.type}.`,
          });
          continue;
        }
        const source = await repos.metricSources.findById(trigger.sourceId);
        evaluations.push(
          scaler.evaluate(trigger, source, {
            now,
            currentReplicas: workload.desiredReplicas,
            formula: spec.formula,
          })
        );
      }

      const result = this.reconciler.reconcile({
        scaledObject: spec,
        workload,
        evaluations,
        now,
        reconcileId: this.ids.nextId('rec') as ReconcileId,
      });

      const updatedWorkload = syncWorkloadPods(
        { ...workload, desiredReplicas: result.decision.finalReplicas },
        now,
        this.ids
      );

      await repos.scaledObjects.save(result.updatedScaledObject);
      await repos.workloads.save(updatedWorkload);
      await repos.reconcileLog.append(result.decision);

      if (result.decision.fallbackActive) {
        this.events.publish({
          type: 'FallbackActivated',
          scaledObjectId: spec.id,
          fallbackReplicas: result.decision.finalReplicas,
          at: now,
        });
      }
      if (result.decision.finalReplicas !== result.decision.previousReplicas) {
        this.events.publish({
          type: 'WorkloadScaled',
          reconcileId: result.decision.id,
          workloadId: workload.id,
          from: result.decision.previousReplicas,
          to: result.decision.finalReplicas,
          reason: result.decision.reason,
          at: now,
        });
      }

      return ok(result.decision);
    });
  }
}
