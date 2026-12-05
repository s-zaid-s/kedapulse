import type { ScalingDecision } from '@kedapulse/core';

export interface SimulationSlaSummary {
  readonly totalTicks: number;
  readonly peakQueueDepth: number;
  readonly totalMessagesProcessed: number;
  readonly scaleUpCount: number;
  readonly scaleDownCount: number;
  readonly flapOscillationCount: number;
  readonly zeroScaleTicks: number;
  readonly totalPodSeconds: number;
}

export function countFlapOscillations(decisions: readonly ScalingDecision[]): number {
  let oscillations = 0;
  let lastDir: -1 | 0 | 1 = 0;

  for (const d of decisions) {
    const dir: -1 | 0 | 1 = d.finalReplicas > d.previousReplicas ? 1 : d.finalReplicas < d.previousReplicas ? -1 : 0;
    if (dir === 0) continue;
    if (lastDir !== 0 && dir !== lastDir) {
      oscillations += 1;
    }
    lastDir = dir;
  }

  return oscillations;
}
