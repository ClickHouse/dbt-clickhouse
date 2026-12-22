import pytest
from dbt.tests.adapter.basic.test_base import BaseSimpleMaterializations


class TestBaseSimpleMaterializations(BaseSimpleMaterializations):
    @pytest.fixture(scope="class")
    def test_config(self, test_config):
        # copy, since the session-scoped config is shared with every other test module;
        # replacing a table with a view requires --full-refresh
        return {**test_config, "require_full_refresh": True}
