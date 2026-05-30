# Dagster Reconciliation POC

Validates Dagster's fit for a **DB-as-brain reconciliation loop** — database tracks desired vs current state, orchestrator closes the gap.

## The pattern

```mermaid
flowchart LR
    DS["desired_state<br/>revision = 3"] --> Gap{"applied_revision<br/>< revision?"}
    CS["current_state<br/>applied_revision = 1"] --> Gap
    Gap -->|yes| Sensor["reconciliation<br/>sensor"]
    Sensor -->|"RunRequest<br/>per stale region"| Chain["ingest → transform → analyze"]
    Chain -->|"update applied_revision = 3"| CS
    Gap -->|no| Wait["wait 30s"]
    Wait --> Gap
```

## Two sensors cooperate

```mermaid
sequenceDiagram
    participant Sensor as reconciliation_sensor<br/>(custom)
    participant DB as SQLite
    participant Ingest as ingest
    participant Eager as eager() automation<br/>(Dagster built-in)
    participant Transform as transform
    participant Analyze as analyze

    Sensor->>DB: get_stale_regions()
    DB-->>Sensor: [{region_a, rev=2, applied=1}]
    Sensor->>Ingest: RunRequest(partition=region_a)

    Ingest->>DB: read desired_state
    Ingest-->>Eager: materialized

    Eager->>Transform: region_a × [low, medium, high]
    Transform-->>Eager: materialized (×3)

    Eager->>Analyze: region_a × [low, medium, high]
    Analyze->>DB: update applied_revision = 2
    Note over DB: gap closed
```

## Why Dagster?

| Dagster | What it gives us |
|---|---|
| Assets | Named, observable outputs with lineage |
| Dynamic partitions | New reaches at runtime, no redeploy |
| Sensors | Custom DB polling = reconciliation loop |
| eager() | Declarative cascade |
| Multi-dim partitions | Per-reach × per-scenario tracking |
| UI | Lineage graph, partition state, run history |

## Demo

```bash
# setup
cd dagster-reconciliation-poc && uv sync
dg dev  # open http://localhost:3000
```

In the UI → **Automation** tab → toggle ON both `reconciliation_sensor` and `default_automation_condition_sensor`.

```bash
# 1. seed 3 regions
uv run python scripts/seed_desired_state.py add region_a region_b region_c
uv run python scripts/show_state.py          # all 3 STALE

# 2. wait ~30s — sensor fires, full chain runs
uv run python scripts/show_state.py          # all 3 current

# 3. bump one region — selective re-execution
uv run python scripts/seed_desired_state.py bump region_a
uv run python scripts/show_state.py          # only region_a STALE

# 4. wait ~30s — only region_a re-processes
uv run python scripts/show_state.py          # all current again

# 5. add a new region at runtime — no restart needed
uv run python scripts/seed_desired_state.py add region_d
# sensor auto-registers partition + runs full chain
```

## Partition fan-out

```mermaid
flowchart LR
    I["ingest<br/>(region_a)"]
    I --> T1["transform<br/>(region_a, low)"]
    I --> T2["transform<br/>(region_a, medium)"]
    I --> T3["transform<br/>(region_a, high)"]
    T1 --> A1["analyze<br/>(region_a, low)"]
    T2 --> A2["analyze<br/>(region_a, medium)"]
    T3 --> A3["analyze<br/>(region_a, high)"]
```

One `ingest` → 3 `transform` → 3 `analyze`.

## DB listening

**Approach: polling.** Sensor queries `WHERE applied_revision < revision` every 30s.

- **Simple** — SQL on a timer
- **Self-healing** — next tick re-discovers gaps after crash
- **Debuggable** — run the same SQL manually
- **Latency** — up to tick interval

## Maps to 2D FIM

| POC | 2D FIM |
|---|---|
| `reconciliation_sensor` polls SQLite | Orchestrator polls Postgres |
| `DynamicPartitionsDefinition("regions")` | Dynamic reach partitions |
| `ingest` → `transform` → `analyze` | `build_model` → `run_scenarios(ND)` → `run_scenarios(KWSE)` |
| `MultiPartitionsDefinition(region × scenario)` | `(reach_id, q, kwse)` |
| `AutomationCondition.eager()` | Cascade from build → ND → KWSE |
| `applied_revision < revision` | Same reconciliation query |

## Project structure

```
src/dagster_reconciliation_poc/
├── definitions.py          # load_from_defs_folder (auto-discovery)
├── state_store.py          # SQLite — plain Python, no Dagster dependency
└── defs/
    ├── assets.py           # ingest → transform → analyze
    ├── resources.py        # StateStoreResource
    └── sensors.py          # reconciliation_sensor + job

scripts/
├── seed_desired_state.py   # add / bump regions
└── show_state.py           # desired vs current table
```

## Tests

```bash
uv run pytest -v
```
