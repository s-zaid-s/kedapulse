# KedaPulse Architecture

KedaPulse follows **Hexagonal Architecture (Ports & Adapters)** across 10 backend TypeScript workspaces:

```
apps/control-plane-api & apps/cluster-chaos
   └── @kedapulse/client
          └── @kedapulse/control-plane
                 ├── @kedapulse/scaler-engine     ──► ports, core
                 ├── @kedapulse/reconcile-engine  ──► scaler-engine, ports, core
                 ├── @kedapulse/cluster-sim       ──► ports, core
                 └── @kedapulse/ports             ──► core
```
