import json

import dagster as dg

from dagster_reconciliation_poc.defs.assets import ingest, regions_partitions
from dagster_reconciliation_poc.defs.resources import StateStoreResource

reconciliation_job = dg.define_asset_job(
    "reconciliation_job",
    selection=[ingest],
)


@dg.sensor(minimum_interval_seconds=30, job=reconciliation_job)
def reconciliation_sensor(
    context: dg.SensorEvaluationContext, state_store: StateStoreResource
) -> dg.SensorResult:
    store = state_store.get_store()
    stale = store.get_stale_regions()

    if not stale:
        return dg.SensorResult(run_requests=[], cursor=context.cursor)

    new_partition_keys = []
    existing = set(context.instance.get_dynamic_partitions("regions"))
    for region in stale:
        if region["region_id"] not in existing:
            new_partition_keys.append(region["region_id"])

    dynamic_partitions_requests = []
    if new_partition_keys:
        dynamic_partitions_requests.append(
            regions_partitions.build_add_request(new_partition_keys)
        )

    run_requests = [
        dg.RunRequest(
            asset_selection=[dg.AssetKey("ingest")],
            partition_key=region["region_id"],
            run_key=f"reconcile_{region['region_id']}_rev{region['revision']}",
        )
        for region in stale
    ]

    cursor_state = {r["region_id"]: r["revision"] for r in stale}

    return dg.SensorResult(
        run_requests=run_requests,
        dynamic_partitions_requests=dynamic_partitions_requests,
        cursor=json.dumps(cursor_state),
    )


@dg.definitions
def defs() -> dg.Definitions:
    return dg.Definitions(sensors=[reconciliation_sensor], jobs=[reconciliation_job])
