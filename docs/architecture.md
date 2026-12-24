# Architecture and implementation plan

```mermaid
flowchart LR
    S[Deterministic simulator] --> P[Transactional producer]
    P --> K[(Kafka transaction log)]
    P --> C[(Compacted publication cursors)]
    K --> B[(Delta Bronze)]
    B --> L[(Delta Silver event ledger)]
    L --> G[(Delta Gold merchant windows)]
    L --> Q[(Delta Gold quality totals)]
    L --> A[(Delta Gold paying customer counts)]
    A --> D[Streamlit]
    G --> D
    Q --> D
    P --> M[Prometheus]
    B --> M
    L --> M
    G --> M
    A --> M
    M --> F[Grafana]
```

The Bronze source owns Kafka positions. Silver owns event admission and the permanent event and lifecycle keys. Gold owns window state and business metrics. Each streaming query has its own checkpoint. The ledger retains both accepted and rejected records so a single commit records the disposition for every input position.

| Phase | Acceptance check |
| --- | --- |
| Contracts and simulator | The seed and start time produce byte-identical events. Independently authored fixtures cover invalid, duplicate, delayed, and reversed events. |
| Kafka and Bronze | A killed producer resumes from a broker-backed cursor. Bronze retains one row per committed Kafka position with bytes and metadata intact. |
| Silver and Gold | Delta stores deterministic dispositions, out-of-order events within the policy update their window, and all Gold measures match an independent batch calculation. |
| Recovery | A forced post-commit Spark process exit recovers with the same checkpoints. A retained Kafka replay preserves business totals. |
| Operations | The local dashboard reads Gold, Prometheus reports pipeline health, and the benchmark saves raw measurements and observed workload evidence. |

The backlog follows that order. Automated recovery and benchmark runs are the release checks. Optional AI is outside this implementation.
