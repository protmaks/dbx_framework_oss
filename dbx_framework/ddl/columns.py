"""Table files: catalog/<layer>/<schema>/<object>/<object>.sql, the columns and descriptions of one table in plain SQL.

The file runs as is anywhere (SQL editor, notebook) and is idempotent. Every fact is written once:
    -- Runtime parameter: catalog. This file is safe to run independently.
    USE CATALOG {{catalog}};
    -- managed only: <name> <type> [NOT NULL] per column, no comments (comment lines start a line)
    CREATE TABLE IF NOT EXISTS <schema>.<object> (
      col BIGINT NOT NULL,
      day DATE
    ) CLUSTER BY (day);
    COMMENT ON TABLE <schema>.<object> IS 'Table description';
    ALTER TABLE <schema>.<object> ALTER COLUMN
      col COMMENT 'Column description',
      day COMMENT 'Day';
    ALTER TABLE <schema>.<object> ALTER COLUMN col SET TAGS ('pii' = 'none');
Only these statements are allowed; strings escape a quote as \\'. A statement ends with ';' at the end of a line.
The comments go in one ALTER (several columns in one statement: Databricks SQL, Databricks Runtime 16.3+), so a
run is one Delta commit; one ALTER per column is accepted too. Tags take one statement per column.

Two modes, told by the file:
  managed (with CREATE TABLE): the framework owns the structure. A missing table is created (columns in file order).
    An existing one gets new columns (ADD COLUMNS), widened types (Delta type widening), nullability, comments and
    tags. Anything destructive fails with a message and is never done automatically: a narrowing or other type
    change, a table column the file lacks.
  docs (no CREATE): the table is created by its loader. Only comments and tags are applied; a missing table is
    skipped, and its loader applies the file right after the first write (sync_object). At deploy (run) a column
    of the file the object lacks is only a warning: the deploy runs before the job that adds it (a model view
    recreated by its next run); after the write (sync_object) it is an error, a wrong file.
Run by hand, the file creates a missing table and re-applies every comment, but cannot add a column to an existing
table or change a type (CREATE TABLE IF NOT EXISTS leaves it as it is); every ALTER is a Delta metadata commit, so do
not run it while a load writes the table. The framework instead compares the file with information_schema and alters
only the differences, every changed column in one ALTER (a Batch; on a runtime before 16.3 it falls back to one
statement per column): a rerun is a no-op, and a change made outside the file (Catalog Explorer, a loader that
recreated the table and lost its comments) is put back.
A column without ALTER ... COMMENT keeps the comment it has. Framework columns (_dbx_*, __START_AT, __END_AT,
__STATUS) get FRAMEWORK_COMMENTS unless the file describes them.
Views (Silver models, MODEL_SQL of dbx_framework/models.py) have a file too, in docs mode: ALTER TABLE does not work on a
view, so a column comment is COMMENT ON COLUMN <schema>.<view>.<column> IS '...' (Databricks SQL, Databricks Runtime
16.1+) and a tag ALTER VIEW ... ALTER COLUMN ... SET TAGS. dbx_framework/models.py also puts these descriptions into the
CREATE VIEW, so a view gets them on any runtime.

Applied by run() over every file at deploy (dbx_framework/ddl/run_ddl.py) and by sync_object() in the job that writes the
table, after the write: a comment change alters Delta metadata, which would fail a concurrent write of the table.
export() writes the file of an existing table, to start one.
"""
import argparse
from dataclasses import dataclass, field
from pathlib import Path
import re
import sys

# Run as a spark_python_task script: put the bundle root on the path so `dbx_framework.*` resolves.
# Databricks runs the file through exec() without `__file__`; the script path is then argv[0].
ROOT = Path(globals().get("__file__", sys.argv[0])).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from dbx_framework.core import layout  # noqa: E402
from dbx_framework.ddl.run_ddl import statements  # noqa: E402
from dbx_framework.observability import log  # noqa: E402


HEADER = "-- Runtime parameter: catalog. This file is safe to run independently."
MANAGED = "managed"
DOCS = "docs"

FRAMEWORK_COMMENTS = {
    "_dbx_event_type": "Framework: event of the source row, UPSERT or DELETE",
    "_dbx_event_time": "Framework: source time of the event (version start of a versioned source)",
    "_dbx_load_id": "Framework: job run id of the load that wrote the row",
    "_dbx_loaded_at": "Framework: time the row was written",
    "_dbx_key_hash": "Framework: hash of the business key",
    "__START_AT": "Start of the version (source system time)",
    "__END_AT": "End of the version, NULL while open",
    "__STATUS": ("SCD2 status: ACTIVE for open versions, INACTIVE for date-closed versions, "
                 "and DELETED for deleted versions."),
}

# Schemas whose tables keep the source types (Landing): a type that differs from the table is an error in the file, never
# widened, since the Landing loader fails on a table type that differs from the source (evolve_lnd).
SOURCE_TYPED = ("lnd_",)

# information_schema.tables.table_type that ALTER TABLE ... ALTER COLUMN works on; a view takes COMMENT ON.
TABLE_TYPES = ("MANAGED", "EXTERNAL")
VIEW_TYPE = "VIEW"
TYPE_WIDENING = "delta.enableTypeWidening"

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TAG_VALUE = re.compile(r"^[A-Za-z0-9_.,:/\- ]*$")
_TYPE_ALIASES = {"long": "bigint", "integer": "int", "short": "smallint", "byte": "tinyint",
                 "dec": "decimal", "numeric": "decimal", "real": "float"}
_INTEGERS = ("tinyint", "smallint", "int", "bigint")
_DECIMAL = re.compile(r"^decimal\((\d+),(\d+)\)$")
_SIMPLE_TYPE = re.compile(r"^[a-z_]+(\(\d+(,\d+)?\))?$")

# Statements of a table file; {{catalog}} is parsed as _PLACEHOLDER.
_PLACEHOLDER = "__catalog__"
_NAME = r"`?([A-Za-z_]\w*)`?"
_TABLE = r"([A-Za-z_]\w*\.[A-Za-z_]\w*)"
_STRING = r"'((?:[^'\\]|\\.)*)'"
_CREATE_HEAD = re.compile(rf"CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+{_TABLE}\s*\(", re.I)
_CREATE_TAIL = re.compile(r"\s*(?:USING\s+DELTA)?\s*(?:CLUSTER\s+BY\s*\(([^)]*)\))?\s*", re.I)
_COLUMN_DEF = re.compile(rf"{_NAME}\s+(.+?)(\s+NOT\s+NULL)?", re.I | re.S)
_NOT_A_TYPE = re.compile(r"\b(COMMENT|DEFAULT|GENERATED|MASK|CONSTRAINT|PRIMARY|NULL)\b", re.I)
_TABLE_COMMENT = re.compile(rf"COMMENT\s+ON\s+TABLE\s+{_TABLE}\s+IS\s+{_STRING}", re.I | re.S)
_ALTER_COLUMN = re.compile(rf"ALTER\s+TABLE\s+{_TABLE}\s+ALTER\s+COLUMN\s+", re.I)
# Views: ALTER TABLE does not work on them, COMMENT ON COLUMN does (Databricks SQL, Databricks Runtime 16.1+).
_COMMENT_ON_COLUMN = re.compile(rf"COMMENT\s+ON\s+COLUMN\s+{_TABLE}\.{_NAME}\s+IS\s+{_STRING}", re.I | re.S)
_VIEW_TAGS = re.compile(rf"ALTER\s+VIEW\s+{_TABLE}\s+ALTER\s+COLUMN\s+{_NAME}\s+SET\s+TAGS\s*\((.*)\)", re.I | re.S)
# One item of ALTER COLUMN a COMMENT '...', b COMMENT '...'; group 3 is the separator (',' or the end).
_COMMENT_ITEM = re.compile(rf"\s*{_NAME}\s+COMMENT\s+{_STRING}\s*(,|$)", re.I | re.S)
_COLUMN_TAGS = re.compile(rf"ALTER\s+TABLE\s+{_TABLE}\s+ALTER\s+COLUMN\s+{_NAME}\s+SET\s+TAGS\s*\((.*)\)", re.I | re.S)
_TAG_PAIR = re.compile(r"\s*'([^'\\]*)'\s*=\s*'([^'\\]*)'\s*")
_ESCAPES = {"n": "\n", "t": "\t", "r": "\r"}


@dataclass(frozen=True)
class Column:
    name: str
    type: str = None
    nullable: bool = True
    comment: str = None
    tags: dict = field(default_factory=dict)


@dataclass(frozen=True)
class TableSpec:
    name: str              # <schema>.<object>
    columns: tuple
    comment: str = None
    cluster_by: tuple = ()
    managed: bool = False  # the file has CREATE TABLE

    @property
    def mode(self):
        return MANAGED if self.managed else DOCS


@dataclass(frozen=True)
class Actual:
    """The table as information_schema shows it; columns keyed by lower case name."""
    table_type: str
    comment: str = None
    columns: dict = field(default_factory=dict)   # name.lower() -> Column (name as in the catalog)


# ---------- file ----------

def _identifier(value, what):
    if not isinstance(value, str) or not _IDENTIFIER.match(value):
        raise ValueError(f"{what}: not an identifier: {value!r}")
    return value


def normalize_type(value):
    """Lower case type without spaces, aliases resolved: 'DECIMAL(18, 2)' -> 'decimal(18,2)', 'long' -> 'bigint'."""
    text = re.sub(r"\s+", "", str(value)).lower()
    base, _, rest = text.partition("(")
    base = _TYPE_ALIASES.get(base, base)
    if base == "decimal" and not rest:
        return "decimal(10,0)"
    return base + ("(" + rest if rest else "")


def _type_sql(value):
    """Upper case for a plain type; a complex one (struct field names) is written as normalized."""
    return value.upper() if _SIMPLE_TYPE.match(value) else value


def _unescape(body):
    return re.sub(r"\\(.)", lambda m: _ESCAPES.get(m.group(1), m.group(1)), body, flags=re.S)


def _closing(text, start):
    """Index of the ')' that closes the '(' at text[start]."""
    depth = 0
    for i in range(start, len(text)):
        depth += {"(": 1, ")": -1}.get(text[i], 0)
        if depth == 0:
            return i
    raise ValueError("unbalanced parentheses in CREATE TABLE")


def _split_columns(text):
    """Column definitions of a CREATE column list: commas inside (...) and <...> do not split."""
    parts, depth, start = [], 0, 0
    for i, ch in enumerate(text):
        depth += {"(": 1, "<": 1, ")": -1, ">": -1}.get(ch, 0)
        if ch == "," and depth == 0:
            parts.append(text[start:i])
            start = i + 1
    parts.append(text[start:])
    return [p.strip() for p in parts if p.strip()]


def parse_sql(text, name):
    """TableSpec of a table file for <schema>.<object>; ValueError lists every problem."""
    found = statements(text, _PLACEHOLDER)
    if not found or found[0] != f"USE CATALOG {_PLACEHOLDER}":
        raise ValueError(f"{name}: the file starts with USE CATALOG {{{{catalog}}}};")
    problems, columns, managed, comment, cluster_by = [], {}, False, None, ()

    def column(column_name, statement):
        key = column_name.lower()
        if key not in columns:
            if managed:
                problems.append(f"column {column_name} is not in CREATE TABLE: {statement[:80]!r}")
            columns[key] = {"name": column_name, "type": None, "nullable": True, "comment": None, "tags": {}}
        return columns[key]

    def same_table(table, statement):
        if table != name:
            problems.append(f"{table} is not the object of the file: {statement[:80]!r}")

    for i, s in enumerate(found[1:]):
        create = _CREATE_HEAD.match(s)
        if create:
            same_table(create.group(1), s)
            if i != 0:
                problems.append("CREATE TABLE comes first, right after USE CATALOG")
            end = _closing(s, create.end() - 1)
            for part in _split_columns(s[create.end():end]):
                d = _COLUMN_DEF.fullmatch(part)
                if not d or _NOT_A_TYPE.search(d.group(2)):
                    problems.append(f"CREATE TABLE column is <name> <type> [NOT NULL], comments in ALTER COLUMN: {part!r}")
                    continue
                if d.group(1).lower() in columns:
                    problems.append(f"column {d.group(1)} is listed twice")
                columns[d.group(1).lower()] = {"name": d.group(1), "type": normalize_type(d.group(2)),
                                               "nullable": not d.group(3), "comment": None, "tags": {}}
            tail = _CREATE_TAIL.fullmatch(s[end + 1:])
            if not tail:
                problems.append(f"after the CREATE column list only USING DELTA and CLUSTER BY (...): {s[end + 1:]!r}")
            elif tail.group(1):
                cluster_by = tuple(c.strip().strip("`") for c in tail.group(1).split(","))
            managed = True
            continue
        m = _TABLE_COMMENT.fullmatch(s)
        if m:
            same_table(m.group(1), s)
            if comment is not None:
                problems.append("COMMENT ON TABLE is given twice")
            comment = _unescape(m.group(2))
            continue
        m = _COMMENT_ON_COLUMN.fullmatch(s)
        if m:
            same_table(m.group(1), s)
            c = column(m.group(2), s)
            if c["comment"] is not None:
                problems.append(f"column {m.group(2)}: COMMENT is given twice")
            c["comment"] = _unescape(m.group(3))
            continue
        m = _COLUMN_TAGS.fullmatch(s) or _VIEW_TAGS.fullmatch(s)
        if m:
            same_table(m.group(1), s)
            c = column(m.group(2), s)
            pairs = m.group(3).split(",")
            for pair in pairs:
                tag = _TAG_PAIR.fullmatch(pair)
                if not tag or not _IDENTIFIER.match(tag.group(1)) or not _TAG_VALUE.match(tag.group(2)):
                    problems.append(f"column {m.group(2)}: tags are 'name' = 'value' with safe characters: {pair!r}")
                    continue
                c["tags"][tag.group(1)] = tag.group(2)
            continue
        m = _ALTER_COLUMN.match(s)
        if m:
            same_table(m.group(1), s)
            pos, separator = m.end(), ","
            while pos < len(s) and separator == ",":
                item = _COMMENT_ITEM.match(s, pos)
                if not item:
                    problems.append(f"ALTER COLUMN of a table file is <column> COMMENT '...' [, ...] "
                                    f"(a quote in a string is \\'): {s[pos:pos + 80]!r}")
                    break
                c = column(item.group(1), s)
                if c["comment"] is not None:
                    problems.append(f"column {item.group(1)}: COMMENT is given twice")
                c["comment"] = _unescape(item.group(2))
                pos, separator = item.end(), item.group(3)
            else:
                if separator == ",":
                    problems.append(f"ALTER COLUMN ends with a comma: {s[-80:]!r}")
            continue
        problems.append(f"only CREATE TABLE IF NOT EXISTS, COMMENT ON TABLE | COLUMN, ALTER TABLE ... ALTER COLUMN ... "
                        f"COMMENT | SET TAGS, ALTER VIEW ... ALTER COLUMN ... SET TAGS are allowed "
                        f"(a quote in a string is \\'): {s[:80]!r}")
    for c in cluster_by:
        if c.lower() not in columns:
            problems.append(f"cluster_by column {c} is not in CREATE TABLE")
    if problems:
        raise ValueError(f"{name}: " + "; ".join(problems))
    return TableSpec(name, tuple(Column(**c) for c in columns.values()), comment, cluster_by, managed)


def object_name(path):
    """<schema>.<object> of catalog/<layer>/<schema>/<object>/<object>.sql."""
    path = Path(path)
    if path.suffix != ".sql" or path.stem != path.parent.name:
        raise ValueError(f"{path}: a table file is <object>/<object>.sql")
    return f"{_identifier(path.parent.parent.name, 'schema')}.{_identifier(path.parent.name, 'object')}"


def parse(path):
    path = Path(path)
    return parse_sql(path.read_text(encoding="utf-8"), object_name(path))


def files(root=ROOT):
    return layout.object_files(root)


def file_of(name, root=ROOT):
    return layout.object_file(name, root)


def render(spec, view=False, notes=()):
    """Text of the table file of spec; a column without comment gets a commented-out TODO line.
    view=True: COMMENT ON COLUMN per column (ALTER TABLE does not work on a view). notes: header comment lines."""
    t = spec.name
    out = [HEADER, *(f"-- {n}" for n in notes), "USE CATALOG {{catalog}};", ""]
    if spec.managed:
        cols = ",\n".join(f"  {c.name} {_type_sql(c.type)}{'' if c.nullable else ' NOT NULL'}" for c in spec.columns)
        cluster = f"\nCLUSTER BY ({', '.join(spec.cluster_by)})" if spec.cluster_by else ""
        out += [f"CREATE TABLE IF NOT EXISTS {t} (\n{cols}\n){cluster};", ""]
    if spec.comment is not None:
        out += [f"COMMENT ON TABLE {t} IS {sql_string(spec.comment)};", ""]
    described = [c for c in spec.columns if c.comment is not None]
    if described and view:
        out += [f"COMMENT ON COLUMN {t}.{c.name} IS {sql_string(c.comment)};" for c in described]
    elif described:
        width = max(len(c.name) for c in described)
        items = ",\n".join(f"  {c.name.ljust(width)} COMMENT {sql_string(c.comment)}" for c in described)
        out.append(f"ALTER TABLE {t} ALTER COLUMN\n{items};")
    todo = [c.name for c in spec.columns if c.comment is None]
    if todo:
        out += ["", "-- Not described yet:",
                *(f"--   COMMENT ON COLUMN {t}.{name} IS 'TODO';" if view else f"--   {name} COMMENT 'TODO'"
                  for name in todo)]
    alter = "ALTER VIEW" if view else "ALTER TABLE"
    tagged = [f"{alter} {t} ALTER COLUMN {c.name} SET TAGS ({_tags_sql(c.tags)});" for c in spec.columns if c.tags]
    if tagged:
        out += ["", *tagged]
    return "\n".join(out) + "\n"


# ---------- plan ----------

def sql_string(value):
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _q(name):
    return f"`{name}`"


def _tags_sql(tags):
    return ", ".join(f"'{k}' = '{v}'" for k, v in sorted(tags.items()))


class Batch(str):
    """ALTER TABLE ... ALTER COLUMN of several columns in one statement (Databricks Runtime 16.3+, Databricks SQL).
    singles: the same changes, one column per statement, for an older runtime."""

    def __new__(cls, sql, singles):
        batch = super().__new__(cls, sql)
        batch.singles = singles
        return batch


def _alter_rounds(table, actions):
    """ALTER statements of {column: [action, ...]}: a column appears once per statement, so its n-th action goes in
    the n-th statement; a statement of several columns is a Batch."""
    out = []
    for i in range(max((len(a) for a in actions.values()), default=0)):
        changes = [(name, a[i]) for name, a in actions.items() if len(a) > i]
        singles = [f"ALTER TABLE {table} ALTER COLUMN {_q(n)} {a}" for n, a in changes]
        if len(changes) == 1:
            out.append(singles[0])
        else:
            items = ",\n  ".join(f"{_q(n)} {a}" for n, a in changes)
            out.append(Batch(f"ALTER TABLE {table} ALTER COLUMN\n  {items}", singles))
    return out


def can_widen(old, new):
    """Delta type widening (delta.enableTypeWidening) supports the change without rewriting the data."""
    if old == new:
        return True
    if old in _INTEGERS and new in _INTEGERS:
        return _INTEGERS.index(new) > _INTEGERS.index(old)
    if new == "double" and old in ("float", "tinyint", "smallint", "int"):
        return True
    if old == "date" and new == "timestamp_ntz":
        return True
    a, b = _DECIMAL.match(old), _DECIMAL.match(new)
    if a and b:
        (p1, s1), (p2, s2) = map(int, a.groups()), map(int, b.groups())
        return s2 >= s1 and p2 - s2 >= p1 - s1
    return False


def _comment_of(c):
    """The comment a new column gets: the file's, else the framework comment of a framework column."""
    return c.comment if c.comment is not None else FRAMEWORK_COMMENTS.get(c.name)


def _create_sql(spec, table):
    columns = ",\n  ".join(
        f"{_q(c.name)} {_type_sql(c.type)}{'' if c.nullable else ' NOT NULL'}"
        + (f" COMMENT {sql_string(_comment_of(c))}" if _comment_of(c) is not None else "")
        for c in spec.columns)
    sql = f"CREATE TABLE IF NOT EXISTS {table} (\n  {columns}\n) USING DELTA"
    if spec.cluster_by:
        sql += f"\nCLUSTER BY ({', '.join(_q(c) for c in spec.cluster_by)})"
    if spec.comment is not None:
        sql += f"\nCOMMENT {sql_string(spec.comment)}"
    return sql


def plan(spec, actual, catalog, strict=True):
    """(action, statements, warnings) that bring <catalog>.<spec.name> to the file.

    actual: Actual of the table, None when it does not exist. action: created, updated, unchanged, missing.
    strict=False (deploy): a docs column the object lacks yet is a warning, the rest of the file is applied.
    Raises ValueError when the file needs a change the framework does not make.
    """
    table = f"{catalog}.{spec.name}"
    managed = spec.managed
    if actual is None:
        if not managed:
            return "missing", [], [f"{table} does not exist: its loader creates it and applies the file"]
        sql = [_create_sql(spec, table)]
        sql += [f"ALTER TABLE {table} ALTER COLUMN {_q(c.name)} SET TAGS ({_tags_sql(c.tags)})"
                for c in spec.columns if c.tags]
        return "created", sql, []
    view = actual.table_type == VIEW_TYPE
    if view and managed:
        raise ValueError(f"{table} is a view: its file has no CREATE TABLE (the model notebook defines the view)")
    if not view and actual.table_type not in TABLE_TYPES:
        raise ValueError(f"{table} is a {actual.table_type}: table files describe tables and views only")

    problems, warnings, added, actions, tags, widen = [], [], [], {}, [], False
    described = {c.name.lower() for c in spec.columns}
    for c in spec.columns:
        current = actual.columns.get(c.name.lower())
        if current is None:
            if not managed and strict:
                problems.append(f"column {c.name} is not in the table")
            elif not managed:
                warnings.append(f"{table}: column {c.name} is not in the table yet: its job adds it and applies "
                                f"the file")
            elif not c.nullable:
                problems.append(f"new column {c.name} must be nullable: existing rows have no value")
            else:
                comment = f" COMMENT {sql_string(_comment_of(c))}" if _comment_of(c) is not None else ""
                added.append(f"{_q(c.name)} {_type_sql(c.type)}{comment}")
                tags += [f"ALTER TABLE {table} ALTER COLUMN {_q(c.name)} SET TAGS ({_tags_sql(c.tags)})"] if c.tags else []
            continue
        column = []
        if managed:
            old, new = normalize_type(current.type), c.type
            if old != new:
                if spec.name.startswith(SOURCE_TYPED):
                    problems.append(f"column {c.name}: the table has {old}, the file {new}; the table keeps the "
                                    f"source types, so the file is wrong")
                elif can_widen(old, new):
                    column.append(f"TYPE {_type_sql(new)}")
                    widen = True
                else:
                    problems.append(f"column {c.name}: {old} -> {new} is not a widening; migrate the table by hand")
            if current.nullable != c.nullable:
                column.append(f"{'DROP' if c.nullable else 'SET'} NOT NULL")
        # A framework column listed in CREATE without a comment gets the framework comment, unless it has one.
        wanted = c.comment if c.comment is not None or current.comment else FRAMEWORK_COMMENTS.get(c.name)
        if wanted is not None and (current.comment or "") != wanted:
            column.append(f"COMMENT {sql_string(wanted)}")
        if column:
            actions[c.name] = column
        changed = {k: v for k, v in c.tags.items() if current.tags.get(k) != v}
        if changed:
            tags.append(f"ALTER {'VIEW' if view else 'TABLE'} {table} ALTER COLUMN {_q(c.name)} "
                        f"SET TAGS ({_tags_sql(changed)})")
    for key, current in actual.columns.items():
        if key in described:
            continue
        framework = FRAMEWORK_COMMENTS.get(current.name)
        if framework is not None:
            if not current.comment:
                actions[current.name] = [f"COMMENT {sql_string(framework)}"]
        elif managed:
            problems.append(f"table column {current.name} is not in the file; add it, or drop it by hand")
        else:
            warnings.append(f"{table}: column {current.name} is not described")
    if problems:
        raise ValueError(f"{table} ({spec.mode}): " + "; ".join(problems))
    sql = [f"ALTER TABLE {table} SET TBLPROPERTIES ('{TYPE_WIDENING}' = 'true')"] if widen else []
    if added:
        sql.append(f"ALTER TABLE {table} ADD COLUMNS ({', '.join(added)})")
    if view:
        # Only comments reach here for a view (no CREATE, so no type or nullability); one statement per column.
        sql += [f"COMMENT ON COLUMN {table}.{_q(n)} IS {a[0][len('COMMENT '):]}" for n, a in actions.items()]
    else:
        sql += _alter_rounds(table, actions)
    sql += tags
    if spec.comment is not None and (actual.comment or "") != spec.comment:
        sql.append(f"COMMENT ON TABLE {table} IS {sql_string(spec.comment)}")
    return ("updated" if sql else "unchanged"), sql, warnings


# ---------- catalog ----------

def read_actual(spark, catalog, names):
    """{<schema>.<object>: Actual} of the names that exist in the catalog; three information_schema queries."""
    _identifier(catalog, "catalog")
    pairs = [tuple(_identifier(p, "name") for p in n.split(".")) for n in names]
    if not pairs:
        return {}
    where = " OR ".join(f"(table_schema = '{s}' AND table_name = '{t}')" for s, t in pairs)
    info = f"{catalog}.information_schema"
    tables = {
        f"{r['table_schema']}.{r['table_name']}": Actual(r["table_type"], r["comment"])
        for r in spark.sql(f"SELECT table_schema, table_name, table_type, comment FROM {info}.tables WHERE {where}").collect()
    }
    tags = {}
    tag_where = where.replace("table_schema", "schema_name")
    for r in spark.sql(
            f"SELECT schema_name, table_name, column_name, tag_name, tag_value FROM {info}.column_tags WHERE {tag_where}").collect():
        key = (f"{r['schema_name']}.{r['table_name']}", r["column_name"].lower())
        tags.setdefault(key, {})[r["tag_name"]] = r["tag_value"]
    for r in spark.sql(
            f"SELECT table_schema, table_name, column_name, full_data_type, is_nullable, comment "
            f"FROM {info}.columns WHERE {where} ORDER BY ordinal_position").collect():
        name = f"{r['table_schema']}.{r['table_name']}"
        if name in tables:
            key = r["column_name"].lower()
            tables[name].columns[key] = Column(
                r["column_name"], r["full_data_type"], r["is_nullable"] == "YES", r["comment"], tags.get((name, key), {}))
    return tables


# False once a Batch failed to parse: the runtime is older than 16.3, later batches go one column at a time.
_batches = {"supported": True}


def _is_parse_error(error):
    return "ParseException" in type(error).__name__ or "PARSE_SYNTAX_ERROR" in str(error)


def _execute(spark, statement):
    if isinstance(statement, Batch):
        if _batches["supported"]:
            try:
                spark.sql(str(statement))
                return
            except Exception as e:  # noqa: BLE001 - only a parse error falls back
                if not _is_parse_error(e):
                    raise
                _batches["supported"] = False
                log("  several columns in one ALTER need Databricks Runtime 16.3+: one column per statement")
        for single in statement.singles:
            spark.sql(single)
        return
    spark.sql(statement)


def _apply(spark, catalog, spec, actual, check=False, strict=True):
    action, sql, warnings = plan(spec, actual, catalog, strict)
    for w in warnings:
        log(f"  warning: {w}")
    for statement in sql:
        log(f"  {'would run: ' if check else ''}{' '.join(statement.split())[:160]}")
        if not check:
            _execute(spark, statement)
    log(f"{catalog}.{spec.name}: {spec.mode}, {action}{' (check only)' if check else ''}")
    return action


def sync_object(spark, catalog, name, root=ROOT):
    """Apply the table file of <schema>.<object>, if it has one; call it after the job wrote the table."""
    path = file_of(name, root)
    if not path.exists():
        return None
    spec = parse(path)
    return _apply(spark, catalog, spec, read_actual(spark, catalog, [spec.name]).get(spec.name))


def run(spark, catalog, root=ROOT, check=False):
    """Apply every table file; an error in one file does not stop the others, the run fails at the end.
    check=True only logs what would run and fails on the same errors: use it to try new files against a catalog."""
    specs, errors = [], []
    for path in files(root):
        try:
            specs.append(parse(path))
        except ValueError as e:
            errors.append(str(e))
    actual = read_actual(spark, catalog, [s.name for s in specs])
    actions = {}
    for spec in specs:
        try:
            # Deploy runs before the jobs: a docs object may not have the new columns of its file yet.
            actions[spec.name] = _apply(spark, catalog, spec, actual.get(spec.name), check, strict=False)
        except Exception as e:  # noqa: BLE001 - report every file, fail once at the end
            errors.append(f"{spec.name}: {e}")
    log(f"Table files: {len(specs)}, changed {sum(a in ('created', 'updated') for a in actions.values())}")
    if errors:
        raise ValueError("Table files failed:\n" + "\n".join(errors))
    return actions


def export(spark, catalog, name, types=True):
    """Text of a table file for an existing table, with its comments and tags; types=False writes a docs file
    (no CREATE, framework columns left to FRAMEWORK_COMMENTS)."""
    actual = read_actual(spark, catalog, [name]).get(name)
    if actual is None:
        raise ValueError(f"{catalog}.{name} does not exist")
    view = actual.table_type == VIEW_TYPE
    types = types and not view
    columns = tuple(
        Column(c.name, normalize_type(c.type) if types else None, c.nullable or not types, c.comment, dict(c.tags))
        for c in actual.columns.values() if types or c.name not in FRAMEWORK_COMMENTS)
    return render(TableSpec(name, columns, actual.comment, (), types), view=view)


def parse_args(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--export", help="<schema>.<object>: print its table file instead of applying the files")
    parser.add_argument("--docs", action="store_true", help="with --export: no CREATE (docs mode)")
    parser.add_argument("--check", action="store_true", help="log what the files would change, change nothing")
    return parser.parse_args(argv)


def main(argv=None):
    from pyspark.sql import SparkSession

    args = parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    if args.export:
        print(export(spark, args.catalog, args.export, types=not args.docs))
    else:
        run(spark, args.catalog, check=args.check)


if __name__ == "__main__":
    main()
