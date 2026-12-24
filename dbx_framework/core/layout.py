"""Where the files of a schema and of a table are: the only place that knows the folders of catalog/.

  catalog/<layer>/<schema>/<schema>.sql              DDL of the schema
  catalog/<layer>/<schema>/<object>/<object>.<ext>   files of one table or view: .sql, .json, .py

A layer folder starts with its number (03_silver), so the layers need no list here. The layer only groups the folders:
it is not part of any name in Unity Catalog. A folder of catalog/ without a number is not read.
"""
from pathlib import Path, PurePosixPath
import re


CATALOG = "catalog"
_LAYER = re.compile(r"^\d+_")


def schema_dirs(root):
    """The folders of all schemas, by the name of the schema whatever its layer."""
    found = {}
    for path in Path(root, CATALOG).glob("*/*"):
        if not _LAYER.match(path.parent.name) or not path.is_dir():
            continue
        if path.name.startswith((".", "__")):  # .ipynb_checkpoints, __pycache__
            continue
        if path.name in found:
            raise ValueError(f"Schema {path.name} is in two folders: {found[path.name]} and {path}")
        found[path.name] = path
    return [found[name] for name in sorted(found)]


def schema_files(root):
    """The DDL files of the schemas, by the name of the schema."""
    files = [folder / f"{folder.name}.sql" for folder in schema_dirs(root)]
    return [path for path in files if path.is_file()]


def object_files(root, suffix=".sql"):
    """<object>/<object><suffix> of every schema, by the name of the schema and of the object."""
    return [path for schema in schema_dirs(root) for path in sorted(schema.glob(f"*/*{suffix}"))
            if path.name == f"{path.parent.name}{suffix}"]


def object_file(name, root, suffix=".sql"):
    """The file of <schema>.<object>; it may not exist."""
    schema, table = name.split(".")
    folder = next((path for path in schema_dirs(root) if path.name == schema), Path(root, CATALOG, schema))
    return folder / table / f"{table}{suffix}"


def object_of(path):
    """'.../catalog/<layer>/<schema>/<object>/<object>.py' -> '<schema>.<object>', with or without the extension; None
    for any other path. Reads the text of the path only: a job passes the path of a notebook in the workspace."""
    path = PurePosixPath(path)
    if len(path.parts) < 5:
        return None
    catalog, layer, schema, folder, _ = path.parts[-5:]
    return f"{schema}.{folder}" if catalog == CATALOG and _LAYER.match(layer) and path.stem == folder else None
