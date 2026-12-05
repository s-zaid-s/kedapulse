import {
  DomainError, err, ok,
  type JobRun, type MetricSourceId, type MetricSourceState, type Namespace,
  type Result, type ScalableWorkload, type ScaledJob, type ScaledJobId,
  type ScaledObject, type ScaledObjectId, type ScalingDecision, type TriggerAuthentication,
} from '@kedapulse/core';
import type {
  CreateScaledJobInput, CreateScaledObjectInput, CreateWorkloadInput,
  IKedaPulseClient, RegisterMetricSourceInput, TrafficTickSummary,
} from '@kedapulse/ports';

export interface HttpResponse<T = unknown> {
  readonly status: number;
  readonly body: T;
}

export interface HttpTransport {
  request<T>(method: 'GET' | 'POST', path: string, body?: unknown): Promise<HttpResponse<T>>;
}

interface ErrorEnvelope {
  readonly error?: { readonly code?: DomainError['code']; readonly message?: string };
}

function toResult<T>(res: HttpResponse<T | ErrorEnvelope>): Result<T> {
  if (res.status >= 200 && res.status < 300) return ok(res.body as T);
  const env = res.body as ErrorEnvelope;
  return err(new DomainError(env.error?.code ?? 'VALIDATION_ERROR', env.error?.message ?? 'KedaPulse API error.'));
}

export class KedaPulseHttpClient implements IKedaPulseClient {
  constructor(private readonly transport: HttpTransport) {}

  async createWorkload(input: CreateWorkloadInput): Promise<Result<ScalableWorkload>> {
    return toResult(await this.transport.request('POST', '/api/v1/workloads', input));
  }

  async listWorkloads(namespace?: Namespace): Promise<readonly ScalableWorkload[]> {
    const q = namespace ? `?namespace=${namespace}` : '';
    const res = await this.transport.request<{ workloads: readonly ScalableWorkload[] }>('GET', `/api/v1/workloads${q}`);
    return res.status === 200 ? res.body.workloads : [];
  }

  async registerTriggerAuth(namespace: string, name: string, secretKeys: readonly string[]): Promise<Result<TriggerAuthentication>> {
    return toResult(await this.transport.request('POST', '/api/v1/trigger-auths', { namespace, name, secretKeys }));
  }

  async registerMetricSource(input: RegisterMetricSourceInput): Promise<Result<MetricSourceState>> {
    return toResult(await this.transport.request('POST', '/api/v1/metrics/sources', input));
  }

  async updateMetricSource(sourceId: MetricSourceId, value: number, healthy = true, errorMessage?: string): Promise<Result<MetricSourceState>> {
    return toResult(await this.transport.request('POST', `/api/v1/metrics/sources/${sourceId}`, { value, healthy, errorMessage }));
  }

  async createScaledObject(input: CreateScaledObjectInput): Promise<Result<ScaledObject>> {
    return toResult(await this.transport.request('POST', '/api/v1/scaled-objects', input));
  }

  async setScaledObjectPaused(scaledObjectId: ScaledObjectId, paused: boolean, pausedReplicas?: number): Promise<Result<ScaledObject>> {
    return toResult(await this.transport.request('POST', `/api/v1/scaled-objects/${scaledObjectId}/pause`, { paused, pausedReplicas }));
  }

  async listScaledObjects(namespace?: Namespace): Promise<readonly ScaledObject[]> {
    const q = namespace ? `?namespace=${namespace}` : '';
    const res = await this.transport.request<{ scaledObjects: readonly ScaledObject[] }>('GET', `/api/v1/scaled-objects${q}`);
    return res.status === 200 ? res.body.scaledObjects : [];
  }

  async reconcileScaledObject(scaledObjectId: ScaledObjectId): Promise<Result<ScalingDecision>> {
    return toResult(await this.transport.request('POST', `/api/v1/scaled-objects/${scaledObjectId}/reconcile`, {}));
  }

  async createScaledJob(input: CreateScaledJobInput): Promise<Result<ScaledJob>> {
    return toResult(await this.transport.request('POST', '/api/v1/scaled-jobs', input));
  }

  async reconcileScaledJob(scaledJobId: ScaledJobId): Promise<Result<readonly JobRun[]>> {
    return toResult(await this.transport.request('POST', `/api/v1/scaled-jobs/${scaledJobId}/reconcile`, {}));
  }

  async listReconcileDecisions(scaledObjectId?: ScaledObjectId): Promise<readonly ScalingDecision[]> {
    const q = scaledObjectId ? `?scaledObjectId=${scaledObjectId}` : '';
    const res = await this.transport.request<{ decisions: readonly ScalingDecision[] }>('GET', `/api/v1/reconcile/decisions${q}`);
    return res.status === 200 ? res.body.decisions : [];
  }

  async advanceClusterTick(deltaSeconds: number): Promise<TrafficTickSummary> {
    const res = await this.transport.request<TrafficTickSummary>('POST', '/api/v1/cluster/tick', { deltaSeconds });
    return res.body;
  }
}
