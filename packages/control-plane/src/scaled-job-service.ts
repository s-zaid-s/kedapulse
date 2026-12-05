import {
  DomainError, err, ok, parseK8sName, parseNamespace, validateTriggers,
  type IEventBus, type JobRun, type JobRunId, type Result,
  type ScaledJob, type ScaledJobId, type TriggerEvaluation,
} from '@kedapulse/core';
import type {
  CreateScaledJobInput, IClock, IIdGenerator, IScalerRegistry, IUnitOfWork,
} from '@kedapulse/ports';
import { computeScaledJobSpawnCount } from '@kedapulse/reconcile-engine';

export class ScaledJobService {
  constructor(
    private readonly uow: IUnitOfWork,
    private readonly scalers: IScalerRegistry,
    private readonly clock: IClock,
    private readonly ids: IIdGenerator,
    private readonly events: IEventBus
  ) {}

  async createScaledJob(input: CreateScaledJobInput): Promise<Result<ScaledJob>> {
    const nsRes = parseNamespace(input.namespace);
    if (!nsRes.ok) return nsRes;
    const nameRes = parseK8sName(input.name, 'ScaledJob name');
    if (!nameRes.ok) return nameRes;
    if (input.maxReplicaCount < 1) {
      return err(new DomainError('VALIDATION_ERROR', 'ScaledJob maxReplicaCount must be at least 1.'));
    }
    const triggerRes = validateTriggers(input.triggers);
    if (!triggerRes.ok) return triggerRes;

    return this.uow.runInTransaction(async (repos) => {
      const now = this.clock.now();
      const job: ScaledJob = {
        id: this.ids.nextId('sj') as ScaledJobId,
        namespace: nsRes.value,
        name: nameRes.value,
        pollingIntervalSeconds: input.pollingIntervalSeconds ?? 30,
        maxReplicaCount: input.maxReplicaCount,
        pendingJobLimit: input.pendingJobLimit ?? input.maxReplicaCount,
        successfulJobsHistoryLimit: input.successfulJobsHistoryLimit ?? 10,
        failedJobsHistoryLimit: input.failedJobsHistoryLimit ?? 10,
        strategy: input.strategy ?? 'DEFAULT',
        triggers: [...input.triggers],
        paused: false,
        createdAt: now,
        updatedAt: now,
      };
      await repos.scaledJobs.save(job);
      this.events.publish({ type: 'ScaledJobRegistered', scaledJobId: job.id, at: now });
      return ok(job);
    });
  }

  async reconcile(scaledJobId: ScaledJobId): Promise<Result<readonly JobRun[]>> {
    return this.uow.runInTransaction(async (repos) => {
      const spec = await repos.scaledJobs.findById(scaledJobId);
      if (!spec) return err(new DomainError('NOT_FOUND', `ScaledJob "${scaledJobId}" not found.`));

      const now = this.clock.now();
      const evaluations: TriggerEvaluation[] = [];
      for (const trigger of spec.triggers) {
        const scaler = this.scalers.get(trigger.type);
        if (!scaler) continue;
        const source = await repos.metricSources.findById(trigger.sourceId);
        evaluations.push(scaler.evaluate(trigger, source, { now, currentReplicas: 0, formula: 'AVERAGE_VALUE' }));
      }

      const existing = await repos.jobRuns.listByScaledJob(spec.id);
      const activeJobs = existing.filter((r) => r.phase === 'PENDING' || r.phase === 'RUNNING').length;
      const pendingJobs = existing.filter((r) => r.phase === 'PENDING').length;
      const toSpawn = computeScaledJobSpawnCount(spec, evaluations, activeJobs, pendingJobs);

      const spawned: JobRun[] = [];
      for (let i = 0; i < toSpawn; i++) {
        const run: JobRun = {
          id: this.ids.nextId('job') as JobRunId,
          scaledJobId: spec.id,
          phase: 'PENDING',
          itemsAssigned: 1,
          createdAt: now,
        };
        await repos.jobRuns.save(run);
        spawned.push(run);
        this.events.publish({ type: 'JobRunSpawned', scaledJobId: spec.id, jobRunId: run.id, at: now });
      }

      return ok(spawned);
    });
  }
}
