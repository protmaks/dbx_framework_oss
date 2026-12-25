"""Bronze SCD2 view notebooks (catalog/<layer>/bronze_<source>/bronze_<source>__<group>.py, one per group of similar
entities): the configs and the _load_log dataset each src job passes to them."""
import json
from pathlib import Path

import pytest

from dbx_framework.core.layout import object_file, object_files, schema_dirs
from tests.conftest import ROOT, job_tasks


SHARED_KEYS = ("business_keys", "ignore_changes_in")


def read(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def test_every_bronze_config_agrees_with_its_lnd_config():
    # <table>.json only: the folder also holds <table>.pii.json.
    paths = [path for path in object_files(ROOT, ".json") if path.parent.parent.name.startswith("bronze_")]
    assert paths
    for path in paths:
        bronze = read(path)
        lnd = read(object_file(bronze["source_table"], ROOT, ".json"))
        if bronze.get("loader") == "table_to_table":
            continue  # rows are only added: no versions, so no keys to agree on
        assert {k: bronze[k] for k in SHARED_KEYS} == {k: lnd[k] for k in SHARED_KEYS}, path


# Source-aligned Bronze schemas, bronze_<source>; silver_<domain> holds business models.
SOURCE_SCHEMAS = [p for p in schema_dirs(ROOT) if p.name.startswith("bronze_")]


def test_bronze_notebook_tasks_pass_the_configs_of_their_entity():
    pytest.importorskip("yaml")
    tasks = list(job_tasks())
    run = set()
    for path, task in tasks:
        notebook = task.get("notebook_task", {}).get("notebook_path", "")
        notebook = (path.parent / notebook).resolve() if notebook else None
        if notebook is None or notebook.parent not in {s.resolve() for s in SOURCE_SCHEMAS}:
            continue
        run.add(notebook)
        # bronze_<source>__<group>.py runs the entities <group>_*: the name says which tables share it.
        group = notebook.stem.removeprefix(f"{notebook.parent.name}__")
        assert group != notebook.stem, f"{path}: {notebook.name} must be {notebook.parent.name}__<group>.py"
        params = {k: str(v).replace("${workspace.file_path}", str(ROOT))
                  for k, v in task["notebook_task"]["base_parameters"].items()}
        config = Path(params["bronze_config"]).resolve()
        # The Bronze config of an entity of the notebook's schema: catalog/<layer>/<schema>/<entity>/<entity>.json.
        assert (config.parent.parent, config.stem) == (notebook.parent, config.parent.name), path
        assert config.stem.startswith(f"{group}_"), f"{path}: {config.stem} is not of the group {group}"
        bronze = read(params["bronze_config"])
        assert bronze["source_table"] == read(params["lnd_config"])["target_table"]
        # Its _load_log rows (notebook log tasks of the same job; __log_lnd_* name the Landing table) name the view.
        datasets = {dict(zip(p, p[1:]))["--dataset"] for job, t in tasks if job == path
                    for p in [t.get("spark_python_task", {}).get("parameters", [])]
                    if "--dataset" in p and "--notebook" in p}
        assert datasets == {bronze["target_table"]}, path
    assert SOURCE_SCHEMAS
    for schema in SOURCE_SCHEMAS:
        assert {p.resolve() for p in schema.glob("*.py")} <= run, schema
        assert not list(schema.glob("*/*.py")), f"{schema}: Bronze SCD2 runs a shared <schema>__<group>.py"
