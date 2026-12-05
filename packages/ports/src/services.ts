import type {
  FallbackPolicy, HpaBehaviorPolicy, IsoTimestamp, JobRun, MetricAggregation,
  MetricSourceId, MetricSourceState, Namespace, Result, ScalableWorkload,
  ScaledJob, ScaledJobId, ScaledJobStrategy, ScaledObject, ScaledObjectId,
  ScalerTriggerSpec, ScalerType, ScalingDecision, ScalingFormula,
  TriggerAuthentication, TriggerEvaluation, WorkloadId,
} from '@kedapulse/core';

export interface IClock {
  now(): IsoTimestamp;
}

export interface IIdGenerator {
  nextId(prefix: string): string;
}

export interface INetworkGuard {
  install(): void;
  uninstall(): void;
  isActive(): boolean;
}

export interface ScalerContext {
  readonly now: IsoTimestamp;
  readonly currentReplicas: number;
  readonly formula: ScalingFormula;
}

export interface IMetricScaler {
  readonly type: ScalerType;
  evaluate(
    trigger: ScalerTriggerSpec,
    source: MetricSourceState | null,
    context: ScalerContext
  ): TriggerEvaluation;
}

export interface IScalerRegistry {
  register(scaler: IMetricScaler): void;
  get(type: ScalerType): IMetricScaler | null;
}

export interface ReconcileInput {
  readonly scaledObject: ScaledObject;
  readonly workload: ScalableWorkload;
  readonly evaluations: readonly TriggerEvaluation[];
  readonly now: IsoTimestamp;
  readonly reconcileId: import('@kedapulse/core').ReconcileId;
}

export interface ReconcileOutput {
  readonly decision: ScalingDecision;
  readonly updatedScaledObject: ScaledObject;
}

export interface IReconcileEngine {
  reconcile(input: ReconcileInput): ReconcileOutput;
}

export interface CreateWorkloadInput {
  readonly namespace: string;
  readonly name: string;
  readonly initialReplicas: number;
  readonly startupSeconds: number;
  readonly terminationGraceSeconds: number;
  readonly throughputPerPodPerSecond: number;
}

export interface CreateScaledObjectInput {
  readonly namespace: string;
  readonly name: string;
  readonly workloadId: WorkloadId;
  readonly pollingIntervalSeconds?: number;
  readonly cooldownPeriodSeconds?: number;
  readonly idleReplicaCount?: number;
  readonly minReplicaCount: number;
  readonly maxReplicaCount: number;
  readonly aggregation?: MetricAggregation;
  readonly formula?: ScalingFormula;
  readonly triggers: readonly ScalerTriggerSpec[];
  readonly behavior?: HpaBehaviorPolicy;
  readonly fallback?: FallbackPolicy;
}

export interface CreateScaledJobInput {
  readonly namespace: string;
  readonly name: string;
  readonly pollingIntervalSeconds?: number;
  readonly maxReplicaCount: number;
  readonly pendingJobLimit?: number;
  readonly successfulJobsHistoryLimit?: number;
  readonly failedJobsHistoryLimit?: number;
  readonly strategy?: ScaledJobStrategy;
  readonly triggers: readonly ScalerTriggerSpec[];
}

export interface RegisterMetricSourceInput {
  readonly name: string;
  readonly type: ScalerType;
  readonly initialValue: number;
  readonly partitions?: number;
}

export interface TrafficTickSummary {
  readonly timestamp: IsoTimestamp;
  readonly reconciledObjects: number;
  readonly spawnedJobs: number;
  readonly totalReadyReplicas: number;
  readonly totalPendingReplicas: number;
}

export interface IKedaPulseClient {
  createWorkload(input: CreateWorkloadInput): Promise<Result<ScalableWorkload>>;
  listWorkloads(namespace?: Namespace): Promise<readonly ScalableWorkload[]>;
  registerTriggerAuth(namespace: string, name: string, secretKeys: readonly string[]): Promise<Result<TriggerAuthentication>>;
  registerMetricSource(input: RegisterMetricSourceInput): Promise<Result<MetricSourceState>>;
  updateMetricSource(sourceId: MetricSourceId, value: number, healthy?: boolean, errorMessage?: string): Promise<Result<MetricSourceState>>;
  createScaledObject(input: CreateScaledObjectInput): Promise<Result<ScaledObject>>;
  setScaledObjectPaused(scaledObjectId: ScaledObjectId, paused: boolean, pausedReplicas?: number): Promise<Result<ScaledObject>>;
  listScaledObjects(namespace?: Namespace): Promise<readonly ScaledObject[]>;
  reconcileScaledObject(scaledObjectId: ScaledObjectId): Promise<Result<ScalingDecision>>;
  createScaledJob(input: CreateScaledJobInput): Promise<Result<ScaledJob>>;
  reconcileScaledJob(scaledJobId: ScaledJobId): Promise<Result<readonly JobRun[]>>;
  listReconcileDecisions(scaledObjectId?: ScaledObjectId): Promise<readonly ScalingDecision[]>;
  advanceClusterTick(deltaSeconds: number): Promise<TrafficTickSummary>;
}
