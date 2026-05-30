import json
from pathlib import Path

import dagster as dg

from dagster_reconciliation_poc.defs.resources import StateStoreResource

ARTIFACTS_DIR = Path("artifacts")

regions_partitions = dg.DynamicPartitionsDefinition(name="regions")

scenarios_partitions = dg.StaticPartitionsDefinition(["low", "medium", "high"])

region_scenario_partitions = dg.MultiPartitionsDefinition(
    {"region": regions_partitions, "scenario": scenarios_partitions}
)


@dg.asset(partitions_def=regions_partitions)
def ingest(context: dg.AssetExecutionContext, state_store: StateStoreResource) -> None:
    """Fetch/create base data for a region. Analogous to build_model."""
    region_id = context.partition_key
    store = state_store.get_store()
    desired = store.get_desired(region_id)
    if not desired:
        raise ValueError(
            f"No desired_state for region '{region_id}'. "
            "Seed it first: uv run python scripts/seed_desired_state.py add <region_id>"
        )

    artifact_dir = ARTIFACTS_DIR / region_id
    artifact_dir.mkdir(parents=True, exist_ok=True)
    artifact = {
        "region_id": region_id,
        "config": desired["config"],
        "revision": desired["revision"],
        "stage": "ingest",
    }
    (artifact_dir / "ingest.json").write_text(json.dumps(artifact, indent=2))
    context.log.info(f"Ingested region {region_id} at revision {desired['revision']}")


@dg.asset(
    partitions_def=region_scenario_partitions,
    deps=[
        dg.AssetDep(
            "ingest",
            partition_mapping=dg.MultiToSingleDimensionPartitionMapping(
                partition_dimension_name="region"
            ),
        )
    ],
    automation_condition=dg.AutomationCondition.eager(),
)
def transform(context: dg.AssetExecutionContext) -> None:
    """Baseline processing per scenario. Analogous to run_nd_scenarios."""
    keys = context.partition_key.keys_by_dimension
    region_id = keys["region"]
    scenario = keys["scenario"]

    ingest_data = json.loads((ARTIFACTS_DIR / region_id / "ingest.json").read_text())

    artifact_dir = ARTIFACTS_DIR / region_id / "scenarios" / scenario
    artifact_dir.mkdir(parents=True, exist_ok=True)
    artifact = {**ingest_data, "stage": "transform", "scenario": scenario}
    (artifact_dir / "transform.json").write_text(json.dumps(artifact, indent=2))
    context.log.info(f"Transformed region {region_id} scenario {scenario}")


@dg.asset(
    partitions_def=region_scenario_partitions,
    deps=[dg.AssetDep("transform")],
    automation_condition=dg.AutomationCondition.eager(),
)
def analyze(
    context: dg.AssetExecutionContext, state_store: StateStoreResource
) -> None:
    """Derived analysis per scenario. Analogous to run_kwse_scenarios."""
    keys = context.partition_key.keys_by_dimension
    region_id = keys["region"]
    scenario = keys["scenario"]

    transform_data = json.loads(
        (ARTIFACTS_DIR / region_id / "scenarios" / scenario / "transform.json").read_text()
    )

    artifact = {**transform_data, "stage": "analyze", "result": f"complete_{scenario}"}
    (ARTIFACTS_DIR / region_id / "scenarios" / scenario / "analyze.json").write_text(
        json.dumps(artifact, indent=2)
    )

    store = state_store.get_store()
    desired = store.get_desired(region_id)
    if desired:
        store.update_current(region_id, applied_revision=desired["revision"])
    context.log.info(f"Analyzed region {region_id} scenario {scenario}")


@dg.definitions
def defs() -> dg.Definitions:
    return dg.Definitions(assets=[ingest, transform, analyze])
