declare const brand: unique symbol;
export type Brand<T, Name extends string> = T & { readonly [brand]: Name };

export type Namespace = Brand<string, 'Namespace'>;
export type ScaledObjectId = Brand<string, 'ScaledObjectId'>;
export type ScaledJobId = Brand<string, 'ScaledJobId'>;
export type WorkloadId = Brand<string, 'WorkloadId'>;
export type TriggerAuthId = Brand<string, 'TriggerAuthId'>;
export type MetricSourceId = Brand<string, 'MetricSourceId'>;
export type PodId = Brand<string, 'PodId'>;
export type JobRunId = Brand<string, 'JobRunId'>;
export type ReconcileId = Brand<string, 'ReconcileId'>;
export type IsoTimestamp = Brand<string, 'IsoTimestamp'>;

export type ScalerType = 'KAFKA_LAG' | 'QUEUE_DEPTH' | 'CRON' | 'PROMETHEUS';
export type MetricAggregation = 'MAX' | 'SUM' | 'AVG';
export type ScalingFormula = 'AVERAGE_VALUE' | 'RATIO';
export type PodPhase = 'PENDING' | 'RUNNING' | 'TERMINATING' | 'CRASH_LOOP';
export type JobPhase = 'PENDING' | 'RUNNING' | 'SUCCEEDED' | 'FAILED';
export type ScaledJobStrategy = 'DEFAULT' | 'ACCURATE' | 'EAGER';
