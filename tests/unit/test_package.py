"""Smoke tests verifying all TensoriAlpha subpackages import cleanly."""

import importlib

import pytest

SUBPACKAGES = [
    "tensorialpha",
    "tensorialpha.config",
    "tensorialpha.contracts",
    "tensorialpha.ingestion",
    "tensorialpha.transport",
    "tensorialpha.processing",
    "tensorialpha.storage",
    "tensorialpha.observability",
]


@pytest.mark.parametrize("module_name", SUBPACKAGES)
def test_subpackage_imports(module_name: str) -> None:
    module = importlib.import_module(module_name)
    assert module is not None
