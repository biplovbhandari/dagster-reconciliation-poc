import dagster as dg

from dagster_reconciliation_poc.state_store import StateStore


class StateStoreResource(dg.ConfigurableResource):
    db_path: str = "state.db"

    def get_store(self) -> StateStore:
        return StateStore(self.db_path)


@dg.definitions
def defs() -> dg.Definitions:
    return dg.Definitions(
        resources={"state_store": StateStoreResource()},
    )
