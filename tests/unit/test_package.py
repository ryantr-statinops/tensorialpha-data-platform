"""Smoke tests verifying all MarketStream subpackages import cleanly."""

import importlib

import pytest

SUBPACKAGES = [
    "marketstream",
    "marketstream.config",
    "marketstream.contracts",
    "marketstream.ingestion",
    "marketstream.transport",
    "marketstream.processing",
    "marketstream.storage",
    "marketstream.observability",
    "marketstream.dashboard",
]


@pytest.mark.parametrize("module_name", SUBPACKAGES)
def test_subpackage_imports(module_name: str) -> None:
    module = importlib.import_module(module_name)
    assert module is not None
