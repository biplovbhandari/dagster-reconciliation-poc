import dagster as dg
import pytest

from dagster_reconciliation_poc.defs.resources import StateStoreResource
from dagster_reconciliation_poc.defs.sensors import reconciliation_sensor


@pytest.fixture
def state_store_resource(tmp_path):
    return StateStoreResource(db_path=str(tmp_path / "test.db"))


def _eval_sensor(sensor, instance, resource, cursor=None):
    context = dg.build_sensor_context(
        instance=instance,
        cursor=cursor,
        resources={"state_store": resource},
    )
    return sensor(context)


class TestReconciliationSensor:
    def test_skips_when_no_stale_regions(self, store, state_store_resource):
        instance = dg.DagsterInstance.ephemeral()
        result = _eval_sensor(reconciliation_sensor, instance, state_store_resource)
        assert isinstance(result, dg.SensorResult)
        assert result.run_requests == []

    def test_yields_run_request_for_stale_region(self, store, state_store_resource):
        store.upsert_desired("region_a")
        instance = dg.DagsterInstance.ephemeral()
        instance.add_dynamic_partitions("regions", ["region_a"])
        result = _eval_sensor(reconciliation_sensor, instance, state_store_resource)
        assert isinstance(result, dg.SensorResult)
        assert len(result.run_requests) == 1
        assert result.run_requests[0].partition_key == "region_a"

    def test_adds_dynamic_partition_for_new_region(self, store, state_store_resource):
        store.upsert_desired("region_new")
        instance = dg.DagsterInstance.ephemeral()
        result = _eval_sensor(reconciliation_sensor, instance, state_store_resource)
        assert isinstance(result, dg.SensorResult)
        assert len(result.dynamic_partitions_requests) == 1
        req = result.dynamic_partitions_requests[0]
        assert "region_new" in req.partition_keys

    def test_multiple_stale_regions(self, store, state_store_resource):
        store.upsert_desired("region_a")
        store.upsert_desired("region_b")
        store.upsert_desired("region_c")
        store.update_current("region_b", applied_revision=1)
        instance = dg.DagsterInstance.ephemeral()
        result = _eval_sensor(reconciliation_sensor, instance, state_store_resource)
        assert isinstance(result, dg.SensorResult)
        assert len(result.run_requests) == 2
        keys = {r.partition_key for r in result.run_requests}
        assert keys == {"region_a", "region_c"}

    def test_updates_cursor_with_revision_snapshot(self, store, state_store_resource):
        store.upsert_desired("region_a")
        instance = dg.DagsterInstance.ephemeral()
        result = _eval_sensor(reconciliation_sensor, instance, state_store_resource)
        assert result.cursor is not None
