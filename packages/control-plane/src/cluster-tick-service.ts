import type { JobRun } from '@kedapulse/core';
import type { IClock, IIdGenerator, IUnitOfWork, TrafficTickSummary } from '@kedapulse/ports';
import { drainQueueByReadyPods, syncWorkloadPods } from '@kedapulse/cluster-sim';
import type { ScaledJobService } from './scaled-job-service.js';
import type { ScaledObjectService } from './scaled-object-service.js';

export class ClusterTickService {
  constructor(
    private readonly uow: IUnitOfWork,
    private readonly scaledObjects: ScaledObjectService,
    private readonly scaledJobs: ScaledJobService,
    private readonly clock: IClock,
    private readonly ids: IIdGenerator
  ) {}

  async advanceClusterTick(deltaSeconds: number): Promise<TrafficTickSummary> {
    const now = this.clock.now();
    const allObjects = await this.uow.runInTransaction((repos) => repos.scaledObjects.listAll());

    let reconciledObjects = 0;
    for (const obj of allObjects) {
      const res = await this.scaledObjects.reconcile(obj.id);
      if (res.ok) reconciledObjects += 1;
    }

    let spawnedJobs = 0;
    const allJobs = await this.uow.runInTransaction((repos) => repos.scaledJobs.listAll());
    for (const sj of allJobs) {
      await this.advanceJobRuns(sj.id, sj.successfulJobsHistoryLimit, now);
      const spawned = await this.scaledJobs.reconcile(sj.id);
      if (spawned.ok) spawnedJobs += spawned.value.length;
    }

    const stats = await this.uow.runInTransaction(async (repos) => {
      const workloads = await repos.workloads.listAll();
      let totalReadyReplicas = 0;
      let totalPendingReplicas = 0;

      for (const wl of workloads) {
        const synced = syncWorkloadPods(wl, now, this.ids);
        await repos.workloads.save(synced);
        totalReadyReplicas += synced.readyReplicas;
        totalPendingReplicas += synced.pods.filter((p) => p.phase === 'PENDING').length;

        const linkedObjects = allObjects.filter((so) => so.workloadId === synced.id);
        for (const so of linkedObjects) {
          for (const trig of so.triggers) {
            if (trig.type !== 'QUEUE_DEPTH' && trig.type !== 'KAFKA_LAG') continue;
            const src = await repos.metricSources.findById(trig.sourceId);
            if (!src || !src.healthy || src.value <= 0) continue;
            const drained = drainQueueByReadyPods(
              src.value,
              synced.readyReplicas,
              synced.throughputPerPodPerSecond,
              deltaSeconds
            );
            await repos.metricSources.save({ ...src, value: drained.remainingDepth, updatedAt: now });
          }
        }
      }

      return { totalReadyReplicas, totalPendingReplicas };
    });

    return {
      timestamp: now,
      reconciledObjects,
      spawnedJobs,
      totalReadyReplicas: stats.totalReadyReplicas,
      totalPendingReplicas: stats.totalPendingReplicas,
    };
  }

  private async advanceJobRuns(
    scaledJobId: import('@kedapulse/core').ScaledJobId,
    historyLimit: number,
    now: import('@kedapulse/core').IsoTimestamp
  ): Promise<void> {
    await this.uow.runInTransaction(async (repos) => {
      const runs = await repos.jobRuns.listByScaledJob(scaledJobId);
      const updated: JobRun[] = runs.map((run) => {
        if (run.phase === 'PENDING') return { ...run, phase: 'RUNNING' };
        if (run.phase === 'RUNNING') return { ...run, phase: 'SUCCEEDED', completedAt: now };
        return run;
      });
      const succeeded = updated.filter((r) => r.phase === 'SUCCEEDED');
      const active = updated.filter((r) => r.phase !== 'SUCCEEDED');
      const trimmedSucceeded = succeeded.slice(-historyLimit);
      await repos.jobRuns.replaceForScaledJob(scaledJobId, [...active, ...trimmedSucceeded]);
    });
  }
}
