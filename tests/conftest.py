import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from feedpulse.config import DEFAULT_ERROR_LINE, CycleSpec, default_error_rules, load_connectors  # noqa: E402


@pytest.fixture
def connectors_dir() -> Path:
    return ROOT / "connectors"


@pytest.fixture
def connectors(connectors_dir, monkeypatch):
    monkeypatch.setenv("FEEDPULSE_INVENTORY", str(ROOT / "demo" / "inventory.yaml"))
    return {c.name: c for c in load_connectors(connectors_dir)}


@pytest.fixture
def spec() -> CycleSpec:
    return CycleSpec(
        start=re.compile("cycle start"),
        end=re.compile("cycle end"),
        error=re.compile(DEFAULT_ERROR_LINE),
        fetched=re.compile(r"fetched (?P<n>\d+)"),
        sent=re.compile(r"sent (?P<n>\d+)"),
    )


@pytest.fixture
def rules():
    return default_error_rules()
