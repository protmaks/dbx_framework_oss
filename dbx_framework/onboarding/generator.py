"""Create the files of the tables of an onboarding workbook, or show how the project differs from it.

    python -m dbx_framework.onboarding <workbook.xlsx> [--check]

For every row (workbook.py) it writes the Landing config and the load job, and for a table with versions the Bronze config,
dqx.json and the dq_bronze job. These files belong to the workbook: a change made in them by hand is overwritten.
The DDL of the schemas and the Bronze notebook of a new source are created once and then belong to the project.
Nothing is deleted: files of the source that no row makes are listed.
"""
import difflib
import json
from pathlib import Path
import re
import textwrap

import yaml

from dbx_framework.core.layout import object_file, schema_dirs
from dbx_framework.onboarding.workbook import WorkbookError, read_workbook


ROOT = Path(__file__).resolve().parents[2]
TEMPLATES = Path(__file__).with_name("templates")
# The folder of a schema that does not exist yet; an existing one is found by its name (core/layout.py).
LAYER_FOLDERS = {"lnd": "01_landing", "bronze": "02_bronze"}
WIDTH = 120
# The config keys that start a new group: an empty line above them.
GROUP_KEYS = ("business_keys", "initial_from", "casts", "ignore_changes_in")
_PLACEHOLDER = re.compile(r"<([a-z_]+)>")
_SCHEDULE = re.compile(r"^ *# When:.*\n( *)schedule:\n(?:\1 +.*\n)+", re.MULTILINE)


def render(name, values):
    """A template with its <placeholders> filled in; a placeholder without a value is a KeyError."""
    text = (TEMPLATES / name).read_text(encoding="utf-8")
    return _PLACEHOLDER.sub(lambda match: str(values[match[1]]), text)


def disabled(job, reason):
    """The job file with every line commented out, so it is not deployed; the reason on top."""
    lines = [line if line.startswith("#") else f"# {line}" for line in job.splitlines()]
    return "\n".join([f"# Disabled: {reason}", *lines]) + "\n"


def _json_lines(key, value):
    """'  "key": value', a list or an object on several lines when it does not fit into one."""
    line = f"  {json.dumps(key)}: {json.dumps(value)}"
    if isinstance(value, dict) and len(value) > 1:
        items = ",\n".join(f"    {json.dumps(k)}: {json.dumps(v)}" for k, v in value.items())
        return f"  {json.dumps(key)}: {{\n{items}\n  }}"
    if isinstance(value, list) and len(line) >= WIDTH:  # a comma may follow
        items = textwrap.fill(json.dumps(value)[1:-1], WIDTH, initial_indent="    ", subsequent_indent="    ")
        return f"  {json.dumps(key)}: [\n{items}\n  ]"
    return line


def config_text(config):
    """The JSON file of a config."""
    entries = [("\n" if key in GROUP_KEYS else "") + _json_lines(key, value) for key, value in config.items()]
    return "{\n" + ",\n".join(entries) + "\n}\n" if entries else "{}\n"


def schema_folders(source, root):
    """{layer: folder of its schema}, relative to root."""
    known = {path.name: path.relative_to(root).as_posix() for path in schema_dirs(root)}
    return {layer: known.get(f"{layer}_{source}", f"catalog/{folder}/{layer}_{source}")
            for layer, folder in LAYER_FOLDERS.items()}


def bronze_notebook(source, entity, root):
    """The notebook that builds the Bronze table, relative to root: bronze_<source>__<group>.py builds <group>_*.

    The longest group that fits wins; without one it is a new notebook for the source schema of the entity.
    """
    folder, prefix = schema_folders(source, root)["bronze"], f"bronze_{source}__"
    groups = [path.stem.removeprefix(prefix) for path in (root / folder).glob(f"{prefix}*.py")]
    fitting = [group for group in groups if entity.startswith(f"{group}_")]
    return f"{folder}/{prefix}{max(fitting, key=len, default=entity.split('__')[0])}.py"


def silver_notebook(model, root):
    return object_file(model, root, ".py").relative_to(root).as_posix()


def table_files(table, settings, root):
    """{path relative to root: text} of one table."""
    source, entity, silver = settings["source"], table.entity, table.silver_model
    folders = schema_folders(source, root)
    layers = [*table.layers, *(["silver"] if silver else [])]
    schema, model = silver.split(".") if silver else (None, None)
    values = {
        **settings, "entity": entity, "action": "_".join(["src", *layers]), "layers": ",".join(["src", *layers]),
        "schedule": table.schedule, "cluster": table.cluster, "timeout_seconds": table.timeout_seconds,
        "lnd_config": f"{folders['lnd']}/{entity}/{entity}.json",
        "bronze_config": f"{folders['bronze']}/{entity}/{entity}.json",
        "dq_config": f"dq/bronze_{source}/{entity}/dqx.json",
        "bronze_notebook": bronze_notebook(source, entity, root),
        "silver_schema": schema, "model": model, "silver_notebook": silver and silver_notebook(silver, root),
    }
    job = "".join(render(f"src_{layer}.job.yml.tmpl", values) for layer in layers)
    if table.schedule is None:
        job = _SCHEDULE.sub("", job)
    job_path = f"orchestration/src/{source}/{source}__{entity}__{values['action']}.job.yml"
    files = {values["lnd_config"]: config_text(table.lnd), job_path: job}
    dq_path = f"orchestration/dq/bronze/{source}/{source}__{entity}__dq_bronze.job.yml"
    if table.dq is not None:
        files |= {values["bronze_config"]: config_text(table.bronze), values["dq_config"]: config_text(table.dq),
                  dq_path: render("dq_bronze.job.yml.tmpl", values)}
    if table.status == "disabled":
        reason = "not deployed for now. Set _status to created in the workbook and run the generator to deploy it again."
        files |= {path: disabled(files[path], reason) for path in (job_path, dq_path) if path in files}
    elif dq_path in files and "bronze" not in table.layers:
        reason = f"{table.bronze['target_table']} has no Bronze build (layers of the row: lnd), so the DQ would fail."
        files[dq_path] = disabled(files[dq_path], reason)
    return files


def source_files(book, root):
    """{path relative to root: text} of what a new source needs once; only the files that do not exist."""
    source = book.settings["source"]
    folders = schema_folders(source, root)
    layers = ["lnd", *(["bronze"] if any(table.dq is not None for table in book.tables) else [])]
    files = {f"{folders[layer]}/{layer}_{source}.sql":
             render("schema.sql.tmpl", {"schema": f"{layer}_{source}", "layer": layer, "source": source})
             for layer in layers}
    for table in book.tables:
        if "bronze" in table.layers:
            files[bronze_notebook(source, table.entity, root)] = render(
                "bronze_notebook.py.tmpl", {"catalog": default_catalog(root)})
    return {path: text for path, text in files.items() if not (root / path).exists()}


def default_catalog(root):
    """The catalog of the default target of databricks.yml, for a notebook opened by hand; empty without one."""
    targets = yaml.safe_load((root / "databricks.yml").read_text(encoding="utf-8"))["targets"].values()
    return next((target.get("variables", {}).get("catalog", "") for target in targets if target.get("default")), "")


def missing_in_project(book, root):
    """What the workbook names but the project does not have, one line each."""
    def missing(path, where):
        return [] if (root / path).is_file() else [f"{where}: {path} does not exist"]

    settings, problems = book.settings, []
    loader = f"dbx_framework/loads/{settings['loader']}.py"
    if not (ROOT / loader).is_file():  # a part of the framework, not of the project
        problems.append(f"sheet settings, setting loader: {loader} does not exist")
    for folder in sorted((root / "config").iterdir()):
        if folder.is_dir() and folder.name != "base":
            problems += missing(f"config/{folder.name}/connectors/{settings['connector']}",
                                "sheet settings, setting connector")
    for table in book.tables:
        row = f"sheet tables, row {table.row}, column"
        problems += missing(f"orchestration/_job_clusters/{table.cluster}.yml", f"{row} cluster")
        if table.silver_model:
            problems += missing(silver_notebook(table.silver_model, root), f"{row} silver_model")
    return problems


def leftovers(source, files, root):
    """Files of the source of the kinds the generator makes that no row makes: a removed row, a draft, other layers.

    <table>.pii.json is not one of them: it holds the decisions of the data owner.
    """
    folders = schema_folders(source, root)
    kinds = (f"{folders['lnd']}/*/*.json", f"{folders['bronze']}/*/*.json", f"dq/bronze_{source}/*/dqx.json",
             f"orchestration/src/{source}/*.job.yml", f"orchestration/dq/bronze/{source}/*.job.yml")
    found = {path.relative_to(root).as_posix() for kind in kinds for path in root.glob(kind)
             if not path.name.endswith(".pii.json")}
    return sorted(found - set(files))


def generate(workbook, root=ROOT, check=False):
    """Write the files that differ from the workbook; with check only print the differences. Returns their paths.

    A problem in the workbook or a name the project lacks is a WorkbookError, before anything is written.
    """
    book = read_workbook(workbook)
    problems = missing_in_project(book, root)
    if problems:
        raise WorkbookError(workbook, problems)
    files = source_files(book, root)
    for table in book.tables:
        files |= table_files(table, book.settings, root)

    differing = []
    for path, text in sorted(files.items()):
        target = root / path
        old = target.read_text(encoding="utf-8") if target.is_file() else None
        if old == text:
            continue
        differing.append(path)
        print(f"{'new' if old is None else 'changed'}: {path}")
        if check and old is not None:
            print("\n".join(difflib.unified_diff(old.splitlines(), text.splitlines(), "project", "workbook", lineterm="", n=1)))
        if not check:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text, encoding="utf-8", newline="\n")
    for path in leftovers(book.settings["source"], files, root):
        print(f"no row makes it, delete it by hand if it is not needed: {path}")
    print(f"{len(book.tables)} tables, {len(files)} files, {len(differing)} {'differ' if check else 'written'}")
    return differing
