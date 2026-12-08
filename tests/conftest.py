"""Shared pytest fixtures for the FlowForge test-suite."""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from engine.factory import build_engine  # noqa: E402


@pytest.fixture()
def engine(tmp_path):
    """A fully isolated engine (fresh sqlite files, offline mock provider)."""
    built = build_engine(tmp_path, provider_kind="mock")
    try:
        yield built
    finally:
        built.store.close()
        built.service.close()
