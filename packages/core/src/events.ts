import type {
  IsoTimestamp, JobRunId, MetricSourceId, ReconcileId, ScaledJobId, ScaledObjectId, WorkloadId,
} from './primitives.js';

export type DomainEvent =
  | { type: 'ScaledObjectRegistered'; scaledObjectId: ScaledObjectId; workloadId: WorkloadId; at: IsoTimestamp }
  | { type: 'ScaledJobRegistered'; scaledJobId: ScaledJobId; at: IsoTimestamp }
  | { type: 'MetricSourceUpdated'; sourceId: MetricSourceId; value: number; healthy: boolean; at: IsoTimestamp }
  | { type: 'WorkloadScaled'; reconcileId: ReconcileId; workloadId: WorkloadId; from: number; to: number; reason: string; at: IsoTimestamp }
  | { type: 'FallbackActivated'; scaledObjectId: ScaledObjectId; fallbackReplicas: number; at: IsoTimestamp }
  | { type: 'JobRunSpawned'; scaledJobId: ScaledJobId; jobRunId: JobRunId; at: IsoTimestamp };

export type DomainEventListener = (event: DomainEvent) => void;

export interface IEventBus {
  publish(event: DomainEvent): void;
  subscribe(listener: DomainEventListener): () => void;
}
