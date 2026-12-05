# SOLID Principles in KedaPulse

- **SRP:** Metric scaling (`scaler-engine`), HPA reconciliation (`reconcile-engine`), pod lifecycle simulation (`cluster-sim`), and control-plane services are strictly separated.
- **OCP:** New KEDA event scalers (SQS, RabbitMQ, Redis Streams, Azure Service Bus) register via `IScalerRegistry` without modifying reconciliation logic.
- **LSP:** `createOfflineKedaPulseClient()` and `KedaPulseHttpClient` honour the exact same `IKedaPulseClient` contract.
- **ISP:** Persistence is split into 7 focused repository interfaces under `@kedapulse/ports`.
- **DIP:** High-level services and API routes depend strictly on `@kedapulse/ports` and `@kedapulse/core`.
