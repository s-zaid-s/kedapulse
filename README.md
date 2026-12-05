# KedaPulse — Offline-First KEDA Kubernetes Event-Driven Autoscaling Engine

**KedaPulse** is a backend TypeScript monorepo implementing a KEDA-compatible Kubernetes Event-Driven Autoscaling control plane, reconciliation loop, pluggable metric scalers, and a deterministic cluster simulator that runs 100% offline.

## Workspaces

- `@kedapulse/core` — Domain models for `ScaledObject`, `ScaledJob`, `TriggerAuthentication`, `ScalableWorkload`, `PodInstance`, `HpaBehaviorPolicy`, `FallbackPolicy`, and `ScalingDecision`.
- `@kedapulse/ports` — Segregated repository, `IUnitOfWork`, `IMetricScaler`, `IReconcileEngine`, `IClock`, and `IKedaPulseClient` interfaces.
- `@kedapulse/scaler-engine` — Pluggable KEDA scalers (`KafkaLagScaler`, `QueueDepthScaler`, `CronScheduleScaler`, `PrometheusMetricScaler`) and multi-trigger aggregation (`MAX`, `SUM`, `AVG`).
- `@kedapulse/reconcile-engine` — KEDA reconciliation loop with activation thresholds, HPA stabilization windows, step caps, tolerance bands, cooldown scale-to-zero, fallback policies, and `ScaledJob` spawning.
- `@kedapulse/cluster-sim` — Deterministic pod cold-start/drain lifecycle simulator, queue drainer, and flap oscillation SLA metrics.
- `@kedapulse/storage-offline` — Transactional `InMemoryClusterStore`, `ManualClock`, and `OfflineNetworkGuard`.
- `@kedapulse/control-plane` — SRP application services (`WorkloadAndMetricService`, `ScaledObjectService`, `ScaledJobService`, `ClusterTickService`).
- `@kedapulse/client` — Dual-mode SDK (`createOfflineKedaPulseClient` and `KedaPulseHttpClient`).
- `apps/control-plane-api` — In-process REST API router and Node HTTP server.
- `apps/cluster-chaos` — Seeded PRNG traffic-burst and broker-outage chaos runner.
