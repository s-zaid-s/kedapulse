import type {
  DomainError, MetricSourceId, Namespace, Result, ScaledJobId, ScaledObjectId,
} from '@kedapulse/core';
import type {
  CreateScaledJobInput, CreateScaledObjectInput, CreateWorkloadInput,
  IKedaPulseClient, RegisterMetricSourceInput,
} from '@kedapulse/ports';

export interface ApiRequest {
  readonly method: string;
  readonly url: string;
  readonly body?: unknown;
}

export interface ApiResponse {
  readonly status: number;
  readonly body: unknown;
}

function errorToStatus(error: DomainError): number {
  switch (error.code) {
    case 'VALIDATION_ERROR': return 400;
    case 'AUTH_MISSING': return 401;
    case 'NOT_FOUND': return 404;
    case 'CONFLICT': return 409;
    case 'QUOTA_EXCEEDED': return 429;
    case 'SCALER_UNAVAILABLE': return 503;
    default: return 500;
  }
}

function send<T>(result: Result<T>, status = 200): ApiResponse {
  if (result.ok) return { status, body: result.value };
  return {
    status: errorToStatus(result.error),
    body: { error: { code: result.error.code, message: result.error.message } },
  };
}

export function createKedaPulseRouter(client: IKedaPulseClient) {
  return async function handle(req: ApiRequest): Promise<ApiResponse> {
    const parsed = new URL(req.url, 'http://localhost');
    const path = parsed.pathname;

    if (req.method === 'GET' && path === '/api/v1/health') {
      return { status: 200, body: { status: 'ok', service: 'kedapulse-control-plane' } };
    }

    if (req.method === 'POST' && path === '/api/v1/workloads') {
      return send(await client.createWorkload(req.body as CreateWorkloadInput), 201);
    }
    if (req.method === 'GET' && path === '/api/v1/workloads') {
      const ns = (parsed.searchParams.get('namespace') ?? undefined) as Namespace | undefined;
      return { status: 200, body: { workloads: await client.listWorkloads(ns) } };
    }

    if (req.method === 'POST' && path === '/api/v1/trigger-auths') {
      const b = req.body as { namespace: string; name: string; secretKeys: readonly string[] };
      return send(await client.registerTriggerAuth(b.namespace, b.name, b.secretKeys), 201);
    }

    if (req.method === 'POST' && path === '/api/v1/metrics/sources') {
      return send(await client.registerMetricSource(req.body as RegisterMetricSourceInput), 201);
    }

    const srcMatch = path.match(/^\/api\/v1\/metrics\/sources\/([^/]+)$/);
    if (req.method === 'POST' && srcMatch) {
      const b = req.body as { value: number; healthy?: boolean; errorMessage?: string };
      return send(await client.updateMetricSource(srcMatch[1] as MetricSourceId, b.value, b.healthy, b.errorMessage));
    }

    if (req.method === 'POST' && path === '/api/v1/scaled-objects') {
      return send(await client.createScaledObject(req.body as CreateScaledObjectInput), 201);
    }
    if (req.method === 'GET' && path === '/api/v1/scaled-objects') {
      const ns = (parsed.searchParams.get('namespace') ?? undefined) as Namespace | undefined;
      return { status: 200, body: { scaledObjects: await client.listScaledObjects(ns) } };
    }

    const pauseMatch = path.match(/^\/api\/v1\/scaled-objects\/([^/]+)\/pause$/);
    if (req.method === 'POST' && pauseMatch) {
      const b = req.body as { paused: boolean; pausedReplicas?: number };
      return send(await client.setScaledObjectPaused(pauseMatch[1] as ScaledObjectId, b.paused, b.pausedReplicas));
    }

    const recMatch = path.match(/^\/api\/v1\/scaled-objects\/([^/]+)\/reconcile$/);
    if (req.method === 'POST' && recMatch) {
      return send(await client.reconcileScaledObject(recMatch[1] as ScaledObjectId));
    }

    if (req.method === 'POST' && path === '/api/v1/scaled-jobs') {
      return send(await client.createScaledJob(req.body as CreateScaledJobInput), 201);
    }

    const jobRecMatch = path.match(/^\/api\/v1\/scaled-jobs\/([^/]+)\/reconcile$/);
    if (req.method === 'POST' && jobRecMatch) {
      return send(await client.reconcileScaledJob(jobRecMatch[1] as ScaledJobId));
    }

    if (req.method === 'GET' && path === '/api/v1/reconcile/decisions') {
      const id = (parsed.searchParams.get('scaledObjectId') ?? undefined) as ScaledObjectId | undefined;
      return { status: 200, body: { decisions: await client.listReconcileDecisions(id) } };
    }

    if (req.method === 'POST' && path === '/api/v1/cluster/tick') {
      const b = req.body as { deltaSeconds: number };
      return { status: 200, body: await client.advanceClusterTick(b.deltaSeconds) };
    }

    return { status: 404, body: { error: { code: 'NOT_FOUND', message: 'Route not found.' } } };
  };
}
