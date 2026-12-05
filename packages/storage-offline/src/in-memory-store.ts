import type {
  JobRun, MetricSourceId, MetricSourceState, ScaledJob, ScaledJobId,
  ScaledObject, ScaledObjectId, ScalingDecision, ScalableWorkload,
  TriggerAuthId, TriggerAuthentication, WorkloadId,
} from '@kedapulse/core';
import type { IRepositoryRegistry, IUnitOfWork } from '@kedapulse/ports';

export class InMemoryClusterStore implements IUnitOfWork {
  private workloadsMap = new Map<WorkloadId, ScalableWorkload>();
  private scaledObjectsMap = new Map<ScaledObjectId, ScaledObject>();
  private scaledJobsMap = new Map<ScaledJobId, ScaledJob>();
  private jobRunsMap = new Map<ScaledJobId, JobRun[]>();
  private metricSourcesMap = new Map<MetricSourceId, MetricSourceState>();
  private triggerAuthsMap = new Map<TriggerAuthId, TriggerAuthentication>();
  private reconcileLogs: ScalingDecision[] = [];

  readonly repositories: IRepositoryRegistry = {
    workloads: {
      findById: async (id) => this.workloadsMap.get(id) ?? null,
      listAll: async (ns) => [...this.workloadsMap.values()].filter((w) => !ns || w.namespace === ns),
      save: async (w) => { this.workloadsMap.set(w.id, w); },
    },
    scaledObjects: {
      findById: async (id) => this.scaledObjectsMap.get(id) ?? null,
      findByName: async (ns, name) =>
        [...this.scaledObjectsMap.values()].find((s) => s.namespace === ns && s.name === name) ?? null,
      listAll: async (ns) => [...this.scaledObjectsMap.values()].filter((s) => !ns || s.namespace === ns),
      save: async (s) => { this.scaledObjectsMap.set(s.id, s); },
    },
    scaledJobs: {
      findById: async (id) => this.scaledJobsMap.get(id) ?? null,
      listAll: async (ns) => [...this.scaledJobsMap.values()].filter((j) => !ns || j.namespace === ns),
      save: async (j) => { this.scaledJobsMap.set(j.id, j); },
    },
    jobRuns: {
      listByScaledJob: async (id) => [...(this.jobRunsMap.get(id) ?? [])],
      save: async (run) => {
        const current = this.jobRunsMap.get(run.scaledJobId) ?? [];
        const idx = current.findIndex((r) => r.id === run.id);
        if (idx >= 0) current[idx] = run;
        else current.push(run);
        this.jobRunsMap.set(run.scaledJobId, current);
      },
      replaceForScaledJob: async (id, runs) => {
        this.jobRunsMap.set(id, [...runs]);
      },
    },
    metricSources: {
      findById: async (id) => this.metricSourcesMap.get(id) ?? null,
      listAll: async () => [...this.metricSourcesMap.values()],
      save: async (src) => { this.metricSourcesMap.set(src.id, src); },
    },
    triggerAuths: {
      findById: async (id) => this.triggerAuthsMap.get(id) ?? null,
      save: async (auth) => { this.triggerAuthsMap.set(auth.id, auth); },
    },
    reconcileLog: {
      listByScaledObject: async (id) => this.reconcileLogs.filter((d) => d.scaledObjectId === id),
      listAll: async () => [...this.reconcileLogs],
      append: async (decision) => { this.reconcileLogs.push(decision); },
    },
  };

  async runInTransaction<T>(work: (repos: IRepositoryRegistry) => Promise<T>): Promise<T> {
    const snapWorkloads = new Map(this.workloadsMap);
    const snapObjects = new Map(this.scaledObjectsMap);
    const snapJobs = new Map(this.scaledJobsMap);
    const snapRuns = new Map([...this.jobRunsMap.entries()].map(([k, v]) => [k, [...v]]));
    const snapMetrics = new Map(this.metricSourcesMap);
    const snapAuths = new Map(this.triggerAuthsMap);
    const snapLogs = [...this.reconcileLogs];

    try {
      return await work(this.repositories);
    } catch (error) {
      this.workloadsMap = snapWorkloads;
      this.scaledObjectsMap = snapObjects;
      this.scaledJobsMap = snapJobs;
      this.jobRunsMap = snapRuns;
      this.metricSourcesMap = snapMetrics;
      this.triggerAuthsMap = snapAuths;
      this.reconcileLogs = snapLogs;
      throw error;
    }
  }
}
