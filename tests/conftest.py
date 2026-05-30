import pytest

from dagster_reconciliation_poc.state_store import StateStore


@pytest.fixture
def store(tmp_path):
    return StateStore(db_path=str(tmp_path / "test.db"))
