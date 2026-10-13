import uuid

import pytest

from fleet_lakehouse.config import Lakehouse


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from fleet_lakehouse.local_spark import local_spark
    s = local_spark(tmp_path_factory.mktemp("warehouse"), app="fleet-lakehouse-tests")
    yield s
    s.stop()


@pytest.fixture
def lh(tmp_path):
    """A fresh lakehouse per test: own schema, landing folder and checkpoints."""
    return Lakehouse(namespace=f"t_{uuid.uuid4().hex[:8]}", landing=str(tmp_path / "landing"),
                     checkpoints=str(tmp_path / "checkpoints"), max_files_per_trigger=2)
