import type {
  IsoTimestamp, JobPhase, JobRunId, MetricAggregation, MetricSourceId, Namespace,
  PodId, PodPhase, ReconcileId, ScaledJobId, ScaledJobStrategy, ScaledObjectId,
  ScalerType, ScalingFormula, TriggerAuthId, WorkloadId,
} from './primitives.js';

export interface TriggerAuthentication {
  readonly id: TriggerAuthId;
  readonly namespace: Namespace;
  readonly name: string;
  readonly secretKeys: readonly string[];
  readonly createdAt: IsoTimestamp;
}

export interface ScalerTriggerSpec {
  readonly name: string;
  readonly type: ScalerType;
  readonly sourceId: MetricSourceId;
  readonly targetValue: number;
  readonly activationThreshold?: number;
  readonly authRefId?: TriggerAuthId;
  readonly partitionLimit?: number;
  readonly cronStartHour?: number;
  readonly cronEndHour?: number;
  readonly cronDesiredReplicas?: number;
}

export interface HpaBehaviorPolicy {
  readonly scaleUpStabilizationSeconds: number;
  readonly scaleDownStabilizationSeconds: number;
  readonly maxScaleUpStep: number;
  readonly maxScaleDownStep: number;
  readonly tolerance: number;
}

export interface FallbackPolicy {
  readonly failureThreshold: number;
  readonly replicas: number;
}

export interface ReplicaHistorySample {
  readonly timestamp: IsoTimestamp;
  readonly desiredReplicas: number;
}

export interface ScaledObject {
  readonly id: ScaledObjectId;
  readonly namespace: Namespace;
  readonly name: string;
  readonly workloadId: WorkloadId;
  readonly pollingIntervalSeconds: number;
  readonly cooldownPeriodSeconds: number;
  readonly idleReplicaCount?: number;
  readonly minReplicaCount: number;
  readonly maxReplicaCount: number;
  readonly aggregation: MetricAggregation;
  readonly formula: ScalingFormula;
  readonly triggers: readonly ScalerTriggerSpec[];
  readonly behavior: HpaBehaviorPolicy;
  readonly fallback?: FallbackPolicy;
  readonly paused: boolean;
  readonly pausedReplicas?: number;
  readonly consecutiveErrors: number;
  readonly lastActiveAt?: IsoTimestamp;
  readonly recommendationHistory: readonly ReplicaHistorySample[];
  readonly createdAt: IsoTimestamp;
  readonly updatedAt: IsoTimestamp;
}

export interface ScaledJob {
  readonly id: ScaledJobId;
  readonly namespace: Namespace;
  readonly name: string;
  readonly pollingIntervalSeconds: number;
  readonly maxReplicaCount: number;
  readonly pendingJobLimit: number;
  readonly successfulJobsHistoryLimit: number;
  readonly failedJobsHistoryLimit: number;
  readonly strategy: ScaledJobStrategy;
  readonly triggers: readonly ScalerTriggerSpec[];
  readonly paused: boolean;
  readonly createdAt: IsoTimestamp;
  readonly updatedAt: IsoTimestamp;
}

export interface PodInstance {
  readonly id: PodId;
  readonly workloadId: WorkloadId;
  readonly phase: PodPhase;
  readonly createdAt: IsoTimestamp;
  readonly readyAt?: IsoTimestamp;
  readonly terminatingAt?: IsoTimestamp;
}

export interface ScalableWorkload {
  readonly id: WorkloadId;
  readonly namespace: Namespace;
  readonly name: string;
  readonly desiredReplicas: number;
  readonly currentReplicas: number;
  readonly readyReplicas: number;
  readonly startupSeconds: number;
  readonly terminationGraceSeconds: number;
  readonly throughputPerPodPerSecond: number;
  readonly pods: readonly PodInstance[];
  readonly updatedAt: IsoTimestamp;
}

export interface JobRun {
  readonly id: JobRunId;
  readonly scaledJobId: ScaledJobId;
  readonly phase: JobPhase;
  readonly itemsAssigned: number;
  readonly createdAt: IsoTimestamp;
  readonly completedAt?: IsoTimestamp;
}

export interface MetricSourceState {
  readonly id: MetricSourceId;
  readonly name: string;
  readonly type: ScalerType;
  readonly value: number;
  readonly partitions?: number;
  readonly healthy: boolean;
  readonly errorMessage?: string;
  readonly updatedAt: IsoTimestamp;
}

export interface TriggerEvaluation {
  readonly triggerName: string;
  readonly sourceId: MetricSourceId;
  readonly rawMetricValue: number;
  readonly isActive: boolean;
  readonly proposedReplicas: number;
  readonly healthy: boolean;
  readonly errorMessage?: string;
}

export interface ScalingDecision {
  readonly id: ReconcileId;
  readonly scaledObjectId: ScaledObjectId;
  readonly workloadId: WorkloadId;
  readonly previousReplicas: number;
  readonly rawDesiredReplicas: number;
  readonly stabilizedReplicas: number;
  readonly finalReplicas: number;
  readonly active: boolean;
  readonly fallbackActive: boolean;
  readonly cooldownHolding: boolean;
  readonly reason: string;
  readonly triggerEvaluations: readonly TriggerEvaluation[];
  readonly decidedAt: IsoTimestamp;
}
