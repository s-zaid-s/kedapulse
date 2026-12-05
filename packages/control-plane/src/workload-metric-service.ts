import {
  DomainError, err, ok, parseK8sName, parseNamespace,
  type IEventBus, type MetricSourceId, type MetricSourceState,
  type Result, type ScalableWorkload, type TriggerAuthId,
  type TriggerAuthentication, type WorkloadId,
} from '@kedapulse/core';
import type {
  CreateWorkloadInput, IClock, IIdGenerator, IUnitOfWork, RegisterMetricSourceInput,
} from '@kedapulse/ports';
import { syncWorkloadPods } from '@kedapulse/cluster-sim';

export class WorkloadAndMetricService {
  constructor(
    private readonly uow: IUnitOfWork,
    private readonly clock: IClock,
    private readonly ids: IIdGenerator,
    private readonly events: IEventBus
  ) {}

  async createWorkload(input: CreateWorkloadInput): Promise<Result<ScalableWorkload>> {
    const nsRes = parseNamespace(input.namespace);
    if (!nsRes.ok) return nsRes;
    const nameRes = parseK8sName(input.name, 'Workload name');
    if (!nameRes.ok) return nameRes;
    if (input.initialReplicas < 0 || input.startupSeconds < 0 || input.terminationGraceSeconds < 0) {
      return err(new DomainError('VALIDATION_ERROR', 'Replicas and lifecycle timings must be non-negative.'));
    }

    return this.uow.runInTransaction(async (repos) => {
      const now = this.clock.now();
      const base: ScalableWorkload = {
        id: this.ids.nextId('wl') as WorkloadId,
        namespace: nsRes.value,
        name: nameRes.value,
        desiredReplicas: input.initialReplicas,
        currentReplicas: 0,
        readyReplicas: 0,
        startupSeconds: input.startupSeconds,
        terminationGraceSeconds: input.terminationGraceSeconds,
        throughputPerPodPerSecond: Math.max(1, input.throughputPerPodPerSecond),
        pods: [],
        updatedAt: now,
      };
      const synced = syncWorkloadPods(base, now, this.ids);
      await repos.workloads.save(synced);
      return ok(synced);
    });
  }

  async registerTriggerAuth(
    namespaceRaw: string,
    nameRaw: string,
    secretKeys: readonly string[]
  ): Promise<Result<TriggerAuthentication>> {
    const nsRes = parseNamespace(namespaceRaw);
    if (!nsRes.ok) return nsRes;
    const nameRes = parseK8sName(nameRaw, 'TriggerAuthentication name');
    if (!nameRes.ok) return nameRes;
    if (secretKeys.length === 0) {
      return err(new DomainError('VALIDATION_ERROR', 'TriggerAuthentication requires at least one secret key.'));
    }

    return this.uow.runInTransaction(async (repos) => {
      const auth: TriggerAuthentication = {
        id: this.ids.nextId('auth') as TriggerAuthId,
        namespace: nsRes.value,
        name: nameRes.value,
        secretKeys: [...secretKeys],
        createdAt: this.clock.now(),
      };
      await repos.triggerAuths.save(auth);
      return ok(auth);
    });
  }

  async registerMetricSource(input: RegisterMetricSourceInput): Promise<Result<MetricSourceState>> {
    const nameRes = parseK8sName(input.name, 'Metric source name');
    if (!nameRes.ok) return nameRes;
    if (input.initialValue < 0) {
      return err(new DomainError('VALIDATION_ERROR', 'Metric initial value cannot be negative.'));
    }

    return this.uow.runInTransaction(async (repos) => {
      const now = this.clock.now();
      const source: MetricSourceState = {
        id: this.ids.nextId('src') as MetricSourceId,
        name: nameRes.value,
        type: input.type,
        value: input.initialValue,
        ...(input.partitions !== undefined ? { partitions: input.partitions } : {}),
        healthy: true,
        updatedAt: now,
      };
      await repos.metricSources.save(source);
      return ok(source);
    });
  }

  async updateMetricSource(
    sourceId: MetricSourceId,
    value: number,
    healthy = true,
    errorMessage?: string
  ): Promise<Result<MetricSourceState>> {
    if (!Number.isFinite(value) || value < 0) {
      return err(new DomainError('VALIDATION_ERROR', 'Metric value must be a finite non-negative number.'));
    }

    return this.uow.runInTransaction(async (repos) => {
      const existing = await repos.metricSources.findById(sourceId);
      if (!existing) return err(new DomainError('NOT_FOUND', `Metric source "${sourceId}" not found.`));

      const now = this.clock.now();
      const updated: MetricSourceState = {
        ...existing,
        value,
        healthy,
        ...(errorMessage ? { errorMessage } : {}),
        updatedAt: now,
      };
      await repos.metricSources.save(updated);
      this.events.publish({ type: 'MetricSourceUpdated', sourceId, value, healthy, at: now });
      return ok(updated);
    });
  }
}
