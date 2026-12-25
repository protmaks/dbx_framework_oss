"""The governance plugin: a company that needs no personal data checks switches it off, and nothing of it runs."""
import json
import re

import pytest

from dbx_framework.core import layout
from dbx_framework.core.plugins import PluginError, governance_of
from dbx_framework.ddl.columns import file_of, parse
from dbx_framework.governance import classification, pii_file
from dbx_framework.plugins.security.governance.plugin import Governance
from tests.conftest import ROOT, job_tasks


@pytest.fixture
def project(tmp_path):
    """The root of a project with the plugin on in base; project(env, name, settings) writes a settings file."""
    def write(env, name, settings):
        path = tmp_path / "config" / env / f"{name}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(settings), encoding="utf-8")
        return tmp_path

    write("base", "plugins", {"enabled": {"governance": True}})
    write("dev", "governance", {"access_policies": {"pii_readers": ["privacy"]}})
    return write


def test_one_environment_switches_it_off(project, capsys):
    root = project("uat", "plugins", {"enabled": {"governance": False}})
    assert isinstance(governance_of("dev", root), Governance)
    assert governance_of("dev", root).settings["access_policies"] == {"pii_readers": ["privacy"]}
    assert governance_of("uat", root) is None
    assert "Personal data is not checked and not masked: the plugin 'governance' is switched off in uat" in (
        capsys.readouterr().out)


def test_a_project_without_the_plugin_needs_no_settings_of_it(project):
    root = project("base", "plugins", {"enabled": {}})
    assert governance_of("dev", root) is None


def test_no_environment_is_not_taken_for_switched_off():
    with pytest.raises(PluginError, match="No environment"):
        governance_of("")


@pytest.mark.parametrize("settings", [{"acces_policies": {}}, {"access_policies": {"pii_reader": []}}])
def test_a_misspelled_setting_stops_the_load(project, settings):
    root = project("dev", "governance", settings)
    with pytest.raises(ValueError, match="pii_reader|acces_policies"):
        governance_of("dev", root)


def test_the_review_job_passes_when_the_plugin_is_off(monkeypatch):
    monkeypatch.setattr(classification, "governance_of", lambda env: None)
    monkeypatch.setattr(classification, "review", None)  # calling it would fail
    classification.main(["--catalog", "main", "--connector-env", "dev"])


def test_every_load_into_bronze_gets_the_environment():
    pytest.importorskip("yaml")
    for path, task in job_tasks():
        notebook = task.get("notebook_task", {})
        if "/bronze_" in notebook.get("notebook_path", ""):
            assert notebook["base_parameters"].get("connector_env") == "${var.connector_env}", path
        script = task.get("spark_python_task", {})
        if script.get("python_file", "").endswith("/loads/table_to_table.py"):
            parameters = script["parameters"]
            assert parameters[parameters.index("--connector-env") + 1] == "${var.connector_env}", path


def unclassified(name):
    """What would stop a load of the Bronze table name; an ordinary column may be NEW, it is left out until decided."""
    config_path = layout.object_file(name, ROOT, ".json")
    config, columns = json.loads(config_path.read_text(encoding="utf-8")), pii_file.source_columns(config_path)
    if columns is None:
        return [f"{name}: its columns are not known, describe them in its table file .sql"]
    file = pii_file.read(name, ROOT)
    command = f"python -m dbx_framework.governance.pii_file {name}"
    if file is None:
        return [f"{name}: no {pii_file.SUFFIX} file, run {command} --owner <owner>"]
    listed = {column["name"].lower() for column in file.columns}
    absent = [column for column in columns if column.lower() not in listed]
    needed = [*config.get("business_keys", []), *(column["name"] for column in config.get("contract", []))]
    waiting = [column for column in needed if column.lower() in listed - set(file.tags)]
    return ([f"{name}: {absent} are not in its {pii_file.SUFFIX} file, run {command}"] if absent else []) + (
        [f"{name}: the load needs {waiting}, the data owner has to classify them"] if waiting else [])


def test_every_loaded_bronze_table_is_classified():
    """Found in the pull request and not by the load. A table whose jobs are commented out may wait."""
    pytest.importorskip("yaml")
    if not any(governance_of(env) for env in ("dev", "uat", "prd")):
        pytest.skip("the plugin governance is off in every environment")
    # The config of the table is a parameter of the task: .../<schema>/<table>/<table>.json.
    loaded = {f"{schema}.{table}" for _, task in job_tasks()
              for schema, table in re.findall(r"/(bronze_\w+)/(\w+)/\2\.json", json.dumps(task))}
    assert loaded
    problems = [problem for name in sorted(loaded) for problem in unclassified(name)]
    for path in layout.object_files(ROOT, pii_file.SUFFIX):  # the deploy reads all of them
        name = f"{path.parent.parent.name}.{path.parent.name}"
        pii_file.read(name, ROOT)
        table_file = file_of(name, ROOT)
        twice = [c.name for c in parse(table_file).columns if pii_file.TAG in c.tags] if table_file.is_file() else []
        if twice:
            problems.append(f"{name}: the tag {pii_file.TAG} of {twice} is set in the table file too, remove it there")
    assert not problems, "\n".join(problems)


def test_the_framework_reaches_it_through_the_plugin_only():
    """A direct import would run without asking whether the plugin is on."""
    own = (ROOT / "dbx_framework" / "governance", ROOT / "dbx_framework" / "plugins" / "security" / "governance")
    direct = [path.relative_to(ROOT).as_posix() for path in (ROOT / "dbx_framework").rglob("*.py")
              if not any(folder in path.parents for folder in own)
              and re.search(r"^\s*(from|import) dbx_framework\.governance", path.read_text(encoding="utf-8"), re.MULTILINE)]
    assert direct == []
