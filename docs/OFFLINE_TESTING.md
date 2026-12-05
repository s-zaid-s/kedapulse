# Offline Testing Guide

1. `OfflineNetworkGuard` blocks outbound `fetch` calls during every offline test and chaos simulation.
2. `InMemoryClusterStore` provides atomic transactions with full snapshot rollback.
3. `ManualClock` drives polling intervals, pod boot latencies, stabilization windows, and cooldown periods deterministically.
4. `apps/control-plane-api` runs in-process without binding network sockets.
