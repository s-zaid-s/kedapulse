import type { IsoTimestamp } from '@kedapulse/core';
import type { IClock, IIdGenerator, IKedaPulseClient, IScalerRegistry } from '@kedapulse/ports';
import { createDefaultScalerRegistry } from '@kedapulse/scaler-engine';
import { KedaReconcileEngine } from '@kedapulse/reconcile-engine';
import { InMemoryClusterStore } from '@kedapulse/storage-offline';
import {
  ClusterTickService, ScaledJobService, ScaledObjectService,
  SynchronousEventBus, WorkloadAndMetricService,
} from '@kedapulse/control-plane';

export interface OfflineKedaPulseDependencies {
  readonly clock?: IClock;
  readonly ids?: IIdGenerator;
  readonly store?: InMemoryClusterStore;
  readonly scalers?: IScalerRegistry;
}

export function createOfflineKedaPulseClient(deps: OfflineKedaPulseDependencies = {}): IKedaPulseClient {
  let seq = 0;
  const clock: IClock = deps.clock ?? { now: () => new Date().toISOString() as IsoTimestamp };
  const ids: IIdGenerator = deps.ids ?? { nextId: (prefix) => `${prefix}_${++seq}` };
  const store = deps.store ?? new InMemoryClusterStore();
  const scalers = deps.scalers ?? createDefaultScalerRegistry();
  const events = new SynchronousEventBus();

  const workloadsAndMetrics = new WorkloadAndMetricService(store, clock, ids, events);
  const scaledObjects = new ScaledObjectService(store, scalers, new KedaReconcileEngine(), clock, ids, events);
  const scaledJobs = new ScaledJobService(store, scalers, clock, ids, events);
  const ticker = new ClusterTickService(store, scaledObjects, scaledJobs, clock, ids);

  return {
    createWorkload: (input) => workloadsAndMetrics.createWorkload(input),
    listWorkloads: (ns) => store.repositories.workloads.listAll(ns),
    registerTriggerAuth: (ns, name, keys) => workloadsAndMetrics.registerTriggerAuth(ns, name, keys),
    registerMetricSource: (input) => workloadsAndMetrics.registerMetricSource(input),
    updateMetricSource: (id, val, healthy, errMsg) => workloadsAndMetrics.updateMetricSource(id, val, healthy, errMsg),
    createScaledObject: (input) => scaledObjects.createScaledObject(input),
    setScaledObjectPaused: (id, paused, replicas) => scaledObjects.setPaused(id, paused, replicas),
    listScaledObjects: (ns) => store.repositories.scaledObjects.listAll(ns),
    reconcileScaledObject: (id) => scaledObjects.reconcile(id),
    createScaledJob: (input) => scaledJobs.createScaledJob(input),
    reconcileScaledJob: (id) => scaledJobs.reconcile(id),
    listReconcileDecisions: (id) =>
      id ? store.repositories.reconcileLog.listByScaledObject(id) : store.repositories.reconcileLog.listAll(),
    advanceClusterTick: (deltaSeconds) => ticker.advanceClusterTick(deltaSeconds),
  };
}
