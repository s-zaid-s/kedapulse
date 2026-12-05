import type {
  JobRun, MetricSourceId, MetricSourceState, Namespace, ScaledJob, ScaledJobId,
  ScaledObject, ScaledObjectId, ScalingDecision, ScalableWorkload,
  TriggerAuthId, TriggerAuthentication, WorkloadId,
} from '@kedapulse/core';

export interface IWorkloadRepository {
  findById(id: WorkloadId): Promise<ScalableWorkload | null>;
  listAll(namespace?: Namespace): Promise<readonly ScalableWorkload[]>;
  save(workload: ScalableWorkload): Promise<void>;
}

export interface IScaledObjectRepository {
  findById(id: ScaledObjectId): Promise<ScaledObject | null>;
  findByName(namespace: Namespace, name: string): Promise<ScaledObject | null>;
  listAll(namespace?: Namespace): Promise<readonly ScaledObject[]>;
  save(spec: ScaledObject): Promise<void>;
}

export interface IScaledJobRepository {
  findById(id: ScaledJobId): Promise<ScaledJob | null>;
  listAll(namespace?: Namespace): Promise<readonly ScaledJob[]>;
  save(job: ScaledJob): Promise<void>;
}

export interface IJobRunRepository {
  listByScaledJob(scaledJobId: ScaledJobId): Promise<readonly JobRun[]>;
  save(run: JobRun): Promise<void>;
  replaceForScaledJob(scaledJobId: ScaledJobId, runs: readonly JobRun[]): Promise<void>;
}

export interface IMetricSourceRepository {
  findById(id: MetricSourceId): Promise<MetricSourceState | null>;
  listAll(): Promise<readonly MetricSourceState[]>;
  save(source: MetricSourceState): Promise<void>;
}

export interface ITriggerAuthRepository {
  findById(id: TriggerAuthId): Promise<TriggerAuthentication | null>;
  save(auth: TriggerAuthentication): Promise<void>;
}

export interface IReconcileLogRepository {
  listByScaledObject(scaledObjectId: ScaledObjectId): Promise<readonly ScalingDecision[]>;
  listAll(): Promise<readonly ScalingDecision[]>;
  append(decision: ScalingDecision): Promise<void>;
}

export interface IRepositoryRegistry {
  readonly workloads: IWorkloadRepository;
  readonly scaledObjects: IScaledObjectRepository;
  readonly scaledJobs: IScaledJobRepository;
  readonly jobRuns: IJobRunRepository;
  readonly metricSources: IMetricSourceRepository;
  readonly triggerAuths: ITriggerAuthRepository;
  readonly reconcileLog: IReconcileLogRepository;
}

export interface IUnitOfWork {
  runInTransaction<T>(work: (repos: IRepositoryRegistry) => Promise<T>): Promise<T>;
}
