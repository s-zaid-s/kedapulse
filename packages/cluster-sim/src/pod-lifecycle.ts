import type { IsoTimestamp, PodId, PodInstance, ScalableWorkload } from '@kedapulse/core';
import type { IIdGenerator } from '@kedapulse/ports';

export function syncWorkloadPods(
  workload: ScalableWorkload,
  now: IsoTimestamp,
  ids: IIdGenerator
): ScalableWorkload {
  const nowMs = Date.parse(now);
  const nextPods: PodInstance[] = [];

  for (const pod of workload.pods) {
    if (pod.phase === 'TERMINATING') {
      const termMs = pod.terminatingAt ? Date.parse(pod.terminatingAt) : nowMs;
      if ((nowMs - termMs) / 1000 >= workload.terminationGraceSeconds) {
        continue;
      }
      nextPods.push(pod);
      continue;
    }

    if (pod.phase === 'PENDING') {
      const createdMs = Date.parse(pod.createdAt);
      if ((nowMs - createdMs) / 1000 >= workload.startupSeconds) {
        nextPods.push({ ...pod, phase: 'RUNNING', readyAt: now });
      } else {
        nextPods.push(pod);
      }
      continue;
    }

    nextPods.push(pod);
  }

  const activePods = nextPods.filter((p) => p.phase === 'PENDING' || p.phase === 'RUNNING');
  const diff = workload.desiredReplicas - activePods.length;

  if (diff > 0) {
    for (let i = 0; i < diff; i++) {
      const instant = workload.startupSeconds === 0;
      nextPods.push({
        id: ids.nextId('pod') as PodId,
        workloadId: workload.id,
        phase: instant ? 'RUNNING' : 'PENDING',
        createdAt: now,
        ...(instant ? { readyAt: now } : {}),
      });
    }
  } else if (diff < 0) {
    let toTerminate = -diff;
    for (let i = nextPods.length - 1; i >= 0 && toTerminate > 0; i--) {
      const pod = nextPods[i]!;
      if (pod.phase === 'PENDING' || pod.phase === 'RUNNING') {
        if (workload.terminationGraceSeconds === 0) {
          nextPods.splice(i, 1);
        } else {
          nextPods[i] = { ...pod, phase: 'TERMINATING', terminatingAt: now };
        }
        toTerminate -= 1;
      }
    }
  }

  const currentReplicas = nextPods.filter((p) => p.phase !== 'TERMINATING').length;
  const readyReplicas = nextPods.filter((p) => p.phase === 'RUNNING').length;

  return {
    ...workload,
    currentReplicas,
    readyReplicas,
    pods: nextPods,
    updatedAt: now,
  };
}

export function drainQueueByReadyPods(
  currentQueueDepth: number,
  readyReplicas: number,
  throughputPerPodPerSecond: number,
  deltaSeconds: number
): { readonly remainingDepth: number; readonly processed: number } {
  const capacity = Math.max(0, Math.floor(readyReplicas * throughputPerPodPerSecond * deltaSeconds));
  const processed = Math.min(Math.max(0, currentQueueDepth), capacity);
  return {
    remainingDepth: Math.max(0, currentQueueDepth - processed),
    processed,
  };
}
