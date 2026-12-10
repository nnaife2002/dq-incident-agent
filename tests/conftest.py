"""Shared fixtures: one Spark session per test session, isolated data dirs."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from dq_agent.config import Config
from dq_agent.spark import get_spark, stop_spark


@pytest.fixture(scope="session")
def spark():
    session = get_spark("dq-incident-agent-tests")
    yield session
    stop_spark()


@pytest.fixture()
def cfg(tmp_path):
    """A Config rooted at a fresh temp dir, so tests never touch repo data.

    The silver transform is staged into the temp root, mirroring a checkout:
    proposals are drafted against it and applying one writes to the copy,
    never to the repo's real file.
    """
    import shutil

    transform_dir = tmp_path / "transformations"
    transform_dir.mkdir(parents=True, exist_ok=True)
    shutil.copy(
        Path(__file__).resolve().parents[1] / "transformations" / "silver_orders.py",
        transform_dir / "silver_orders.py",
    )
    return Config(root=tmp_path)
