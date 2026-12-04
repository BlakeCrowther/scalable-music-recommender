import importlib

import pytest

# Every module the notebooks import. A broken import fails here instead of mid-run in Spark.
MODULES = [
    "data.utils.data_loader",
    "preparation.utils.clean_data",
    "models.utils.load_model",
    "models.evaluation_metrics",
]


@pytest.mark.parametrize("module_name", MODULES)
def test_module_imports(module_name: str) -> None:
    importlib.import_module(module_name)
