# System architecture

Owners: Pradyumna verifies ingestion and replay, Sai verifies scoring, Naitik verifies database and deployment. This diagram describes the intended architecture. The current runnable component is batch preparation.

```mermaid
flowchart TD
  W[Walmart sales + calendar] --> P[Spark preparation]
  F[Favorita item sales] --> P
  P --> T[Weekly Parquet per retailer]
  T --> M[Calendar-aligned features and model evaluation]
  M --> V[Versioned winning method per retailer]
  T --> J[Weekly forecast job]
  V --> J
  J --> DB[(PostgreSQL)]
  DB --> UI[Planner dashboard]
  UI -->|Order approval or edit| DB
  H[Held-out daily records] --> K[Kafka replay]
  K --> S[Spark stream aggregation]
  S --> R[Replay totals]
  R --> C[Reconcile closed week]
  T --> C
```

The dashboard and scoring job are separate containers. A persistent database stores published forecasts, suggestions and overrides. Parquet and model artifacts have persistent storage outside the application image. During the retrospective demo, publish a forecast from past information first and replay its actual sales afterward. The same retailer/store/item/week and forecast run ID tie the demo together. After deployment, Naitik records the verified host, scheduler and startup commands in [deployment notes](deployment.md).
