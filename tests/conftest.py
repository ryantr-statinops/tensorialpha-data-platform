"""Shared pytest fixtures for TensoriAlpha Platform."""

from pathlib import Path

import pytest


@pytest.fixture
def example_config_path() -> Path:
    """Return path to the repository's example YAML configuration."""
    return Path(__file__).resolve().parents[1] / "configs" / "settings.example.yaml"
