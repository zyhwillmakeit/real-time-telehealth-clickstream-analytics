"""Notebooks cannot run here, but their references to the repository must resolve."""

import ast
import importlib
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
NOTEBOOKS = sorted((ROOT / "notebooks").glob("*.py"))


@pytest.mark.parametrize("path", NOTEBOOKS, ids=lambda path: path.stem)
def test_notebook_compiles_and_project_imports_exist(path):
    tree = ast.parse(path.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module.startswith("telehealth"):
            module = importlib.import_module(node.module)
            for name in node.names:
                assert hasattr(module, name.name), f"{node.module}.{name.name}"


def test_job_templates_reference_existing_notebooks():
    for template in (ROOT / "jobs").glob("*.json"):
        for task in json.loads(template.read_text(encoding="utf-8"))["tasks"]:
            notebook = task["notebook_task"]["notebook_path"].rsplit("/", 1)[1]
            assert (ROOT / "notebooks" / f"{notebook}.py").is_file()
