import { DomainError } from '@kedapulse/core';
import type { INetworkGuard } from '@kedapulse/ports';

export class OfflineNetworkGuard implements INetworkGuard {
  private active = false;
  private originalFetch: typeof globalThis.fetch | undefined;

  install(): void {
    if (this.active) return;
    this.originalFetch = globalThis.fetch;
    globalThis.fetch = (() => {
      throw new DomainError(
        'OFFLINE_NETWORK_BLOCKED',
        'Outbound network calls are blocked in KedaPulse Offline Mode.'
      );
    }) as typeof globalThis.fetch;
    this.active = true;
  }

  uninstall(): void {
    if (!this.active) return;
    if (this.originalFetch) globalThis.fetch = this.originalFetch;
    this.active = false;
  }

  isActive(): boolean {
    return this.active;
  }
}
