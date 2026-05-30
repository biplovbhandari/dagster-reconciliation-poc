class TestUpsertDesired:
    def test_insert_new_region(self, store):
        store.upsert_desired("region_a", '{"param": 1}')
        row = store.get_desired("region_a")
        assert row["region_id"] == "region_a"
        assert row["config"] == '{"param": 1}'
        assert row["revision"] == 1

    def test_update_bumps_revision(self, store):
        store.upsert_desired("region_a", '{"v": 1}')
        store.upsert_desired("region_a", '{"v": 2}')
        row = store.get_desired("region_a")
        assert row["revision"] == 2
        assert row["config"] == '{"v": 2}'


class TestStaleRegions:
    def test_new_region_is_stale(self, store):
        store.upsert_desired("region_a")
        stale = store.get_stale_regions()
        assert len(stale) == 1
        assert stale[0]["region_id"] == "region_a"
        assert stale[0]["applied_revision"] == 0

    def test_caught_up_region_not_stale(self, store):
        store.upsert_desired("region_a")
        store.update_current("region_a", applied_revision=1)
        assert store.get_stale_regions() == []

    def test_bumped_revision_becomes_stale(self, store):
        store.upsert_desired("region_a")
        store.update_current("region_a", applied_revision=1)
        store.upsert_desired("region_a", '{"v": 2}')
        stale = store.get_stale_regions()
        assert len(stale) == 1
        assert stale[0]["revision"] == 2
        assert stale[0]["applied_revision"] == 1

    def test_multiple_regions_mixed(self, store):
        store.upsert_desired("region_a")
        store.upsert_desired("region_b")
        store.update_current("region_a", applied_revision=1)
        stale = store.get_stale_regions()
        assert len(stale) == 1
        assert stale[0]["region_id"] == "region_b"


class TestGetAllState:
    def test_shows_desired_and_current_together(self, store):
        store.upsert_desired("region_a")
        store.upsert_desired("region_b")
        store.update_current("region_a", applied_revision=1)
        rows = store.get_all_state()
        assert len(rows) == 2
        a = next(r for r in rows if r["region_id"] == "region_a")
        b = next(r for r in rows if r["region_id"] == "region_b")
        assert a["applied_revision"] == 1
        assert b["applied_revision"] == 0
