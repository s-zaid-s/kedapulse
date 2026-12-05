import type { IsoTimestamp } from '@kedapulse/core';
import type { IClock } from '@kedapulse/ports';

export class ManualClock implements IClock {
  private epochMs: number;

  constructor(initialIso = '2026-12-04T09:00:00.000Z') {
    this.epochMs = Date.parse(initialIso);
  }

  now(): IsoTimestamp {
    return new Date(this.epochMs).toISOString() as IsoTimestamp;
  }

  advanceSeconds(seconds: number): IsoTimestamp {
    this.epochMs += seconds * 1000;
    return this.now();
  }
}
