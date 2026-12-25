"""Business models: the notebook catalog/<layer>/<schema>/<model>/<model>.py, applied as a view or a table.

The notebook holds the Spark SQL definition of one object in MODEL_SQL:
    CREATE OR REPLACE VIEW <schema>.<model> (<column>, ...) AS <query>
Names in the query are unqualified: they resolve in the catalog of the run (USE CATALOG <catalog>).
The descriptions are in the table file next to the notebook, catalog/<layer>/<schema>/<model>/<model>.sql
(COMMENT ON TABLE, COMMENT ON COLUMN; dbx_framework/ddl/columns.py), as for every layer: with_file() puts them into
the CREATE statement, so the view gets them on any runtime, and the file is part of the definition hash, so a changed
description recreates the view. A COMMENT still written in MODEL_SQL is used for a column the file does not describe.
The notebook applies it with apply(spark, catalog, MODEL_SQL, materialization), materialization from the src job of
its Bronze source (<source>__<src_schema>__<src_object> - [src_lnd_bronze_silver]), which runs it after the Bronze step:
  view:  created only when the definition changed (or the object is missing or was a table); otherwise untouched.
  table: CREATE OR REPLACE TABLE when the definition changed, otherwise INSERT OVERWRITE: the data is rebuilt every run,
         as in the Bronze tables, while comments, tags and grants of the table stay.
The definition hash (MODEL_SQL without comment lines, plus the materialization) is kept in the table property
dbx_framework.definition_hash of the object, so a rerun with the same file is a no-op for a view.
"""
from dataclasses import dataclass, replace
import hashlib
import re

from dbx_framework.ddl import columns as table_files
from dbx_framework.ddl.run_ddl import statements


VIEW = "view"
TABLE = "table"
MATERIALIZATIONS = (VIEW, TABLE)
HASH_PROPERTY = "dbx_framework.definition_hash"
# information_schema.tables.table_type of a view; any other type (MANAGED, EXTERNAL) is a table.
VIEW_TYPE = "VIEW"

_HEADER = re.compile(r"^CREATE\s+OR\s+REPLACE\s+(?:VIEW|TABLE)\s+([A-Za-z_][\w]*\.[A-Za-z_][\w]*)\s*\(", re.IGNORECASE)
_STRING = r"'((?:[^'\\]|\\.)*)'"
_COLUMN = re.compile(r"\s*([A-Za-z_]\w*|`[^`]+`)(?:\s+COMMENT\s+" + _STRING + r")?\s*([,)])", re.IGNORECASE)
_TAIL = re.compile(r"\s*(?:COMMENT\s+" + _STRING + r"\s+)?AS\s+(.+)$", re.IGNORECASE | re.DOTALL)
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


@dataclass(frozen=True)
class Model:
    name: str          # <schema>.<model>
    columns: tuple     # ((column, comment or None), ...) in the order of the query
    comment: str       # SQL string body, quotes escaped as in the file; None: no table comment
    query: str
    definition: str    # the CREATE statement as written, for the hash


def parse_model(text, catalog):
    """The Model of MODEL_SQL: one CREATE OR REPLACE VIEW|TABLE statement (comment lines and an optional
    USE CATALOG {{catalog}} before it are ignored)."""
    found = statements(text, catalog)
    if found and found[0] == f"USE CATALOG {catalog}":
        found = found[1:]
    if len(found) != 1:
        raise ValueError("MODEL_SQL is one CREATE OR REPLACE VIEW statement")
    create = found[0]
    header = _HEADER.match(create)
    if not header:
        raise ValueError(f"Not CREATE OR REPLACE VIEW <schema>.<model> (<columns>): {create[:80]!r}")
    columns, pos = [], header.end()
    while True:
        column = _COLUMN.match(create, pos)
        if not column:
            raise ValueError(f"{header.group(1)}: column list is not <column> COMMENT '...', at {create[pos:pos + 80]!r}")
        columns.append((column.group(1), column.group(2)))
        pos = column.end()
        if column.group(3) == ")":
            break
    tail = _TAIL.match(create, pos)
    if not tail:
        raise ValueError(f"{header.group(1)}: expected [COMMENT '...'] AS <query> after the column list")
    return Model(header.group(1), tuple(columns), tail.group(1), tail.group(2).strip(), create)


def with_file(model, root=table_files.ROOT):
    """The model with the descriptions of its table file catalog/<layer>/<schema>/<model>/<model>.sql, if it has one.

    A column the file describes takes that comment; any other keeps its MODEL_SQL comment, a framework column without
    one (__START_AT, ...) gets the framework comment. The file text joins the definition, so it is in the hash.
    """
    path = table_files.file_of(model.name, root)
    if not path.exists():
        return model
    text = path.read_text(encoding="utf-8")
    spec = table_files.parse_sql(text, model.name)
    if spec.managed:
        raise ValueError(f"{path}: the file of a model has no CREATE TABLE, the notebook defines the object")
    names = {c.lower() for c, _ in model.columns}
    unknown = sorted(c.name for c in spec.columns if c.name.lower() not in names)
    if unknown:
        raise ValueError(f"{path}: columns the model does not have: {unknown}")

    def body(value):
        return table_files.sql_string(value)[1:-1]

    described = {c.name.lower(): body(c.comment) for c in spec.columns if c.comment is not None}
    framework = {k: body(v) for k, v in table_files.FRAMEWORK_COMMENTS.items()}
    merged = tuple(
        (c, described.get(c.lower(), comment if comment is not None else framework.get(c)))
        for c, comment in model.columns)
    return replace(model, columns=merged, comment=body(spec.comment) if spec.comment is not None else model.comment,
                   definition=f"{model.definition}\n-- {path.name}\n{text}")


def definition_hash(model, materialization):
    return hashlib.sha256(f"{materialization}\n{model.definition}".encode("utf-8")).hexdigest()


def _column_list(model):
    return ",\n  ".join(c if comment is None else f"{c} COMMENT '{comment}'" for c, comment in model.columns)


def _named_query(model):
    """The query with the column names of the file, by position, as the view column list names them."""
    names = ", ".join(c for c, _ in model.columns)
    return f"SELECT * FROM (\n{model.query}\n) AS q({names})"


def plan(model, materialization, existing_type, existing_hash):
    """(action, statements) that bring the object to the model.

    existing_type: information_schema.tables.table_type of the object, None when it does not exist.
    existing_hash: its dbx_framework.definition_hash, None when it has none.
    """
    if materialization not in MATERIALIZATIONS:
        raise ValueError(f"materialization {materialization!r}: {', '.join(MATERIALIZATIONS)}")
    wanted = definition_hash(model, materialization)
    is_view = existing_type == VIEW_TYPE
    sql = []
    if existing_type is not None and is_view != (materialization == VIEW):
        sql.append(f"DROP {'VIEW' if is_view else 'TABLE'} {model.name}")
        existing_type = None
    properties = f"TBLPROPERTIES ('{HASH_PROPERTY}' = '{wanted}')"
    comment = "" if model.comment is None else f"COMMENT '{model.comment}'\n"
    if materialization == VIEW:
        if existing_type is not None and existing_hash == wanted:
            return "unchanged", sql
        sql.append(
            f"CREATE OR REPLACE VIEW {model.name} (\n  {_column_list(model)}\n)\n"
            f"{comment}{properties}\nAS\n{model.query}")
        return ("replaced" if existing_type else "created"), sql
    if existing_type is not None and existing_hash == wanted:
        sql.append(f"INSERT OVERWRITE {model.name}\n{_named_query(model)}")
        return "refreshed", sql
    sql.append(f"CREATE OR REPLACE TABLE {model.name}\n{comment}{properties}\nAS\n{_named_query(model)}")
    sql += [f"ALTER TABLE {model.name} ALTER COLUMN {c} COMMENT '{comment}'"
            for c, comment in model.columns if comment is not None]
    return ("replaced" if existing_type else "created"), sql


def existing(spark, catalog, name):
    """(table_type, definition hash) of <catalog>.<name>; (None, None) when it does not exist."""
    schema, table = name.split(".")
    if not (_IDENTIFIER.match(catalog) and _IDENTIFIER.match(schema) and _IDENTIFIER.match(table)):
        raise ValueError(f"Unsafe name: {catalog}.{name}")
    rows = spark.sql(
        f"SELECT table_type FROM {catalog}.information_schema.tables "
        f"WHERE table_schema = '{schema}' AND table_name = '{table}'").collect()
    if not rows:
        return None, None
    properties = {r[0]: r[1] for r in spark.sql(f"SHOW TBLPROPERTIES {catalog}.{name}").collect()}
    return rows[0][0], properties.get(HASH_PROPERTY)


def apply(spark, catalog, text, materialization):
    """Apply MODEL_SQL of a model notebook with the descriptions of its table file; returns the _load_log result."""
    model = with_file(parse_model(text, catalog))
    table_type, current_hash = existing(spark, catalog, model.name)
    action, sql = plan(model, materialization, table_type, current_hash)
    spark.sql(f"USE CATALOG {catalog}")
    for statement in sql:
        print(statement.split("\n", 1)[0], flush=True)
        spark.sql(statement)
    if action in ("created", "replaced"):
        # CREATE OR REPLACE may drop the tags of the columns, and with them the masks (dbx_framework/governance).
        table_files.sync_object(spark, catalog, model.name)
    print(f"{catalog}.{model.name}: {materialization}, {action}", flush=True)
    result = {"metrics": {"materialization": materialization, "action": action}}
    if materialization == TABLE:
        result["total_rows"] = spark.table(f"{catalog}.{model.name}").count()
    return result
