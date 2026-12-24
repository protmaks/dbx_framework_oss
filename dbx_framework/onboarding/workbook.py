"""Read the onboarding workbook of a source: a row of the sheet tables is a table of the source.

read_workbook() returns the settings of the source and, for every table, the configs its files are generated from.
All problems are reported at once, each with its sheet, row and column. Only the rules of the cells are here: the
rules of the configs are those of the loader (config/configs.py) and of the DQ (dq/inputs.py).
"""
from dataclasses import dataclass
from datetime import datetime
import re
from zoneinfo import ZoneInfo

import openpyxl

from dbx_framework.config.configs import ConfigError, check_load_config, layer_table_name
from dbx_framework.dq.inputs import SAMPLE_ROWS, dq_config, validate, with_dq_config


GENERATED = ("new", "created", "disabled")
IGNORED = ("draft", "skip")


@dataclass(frozen=True)
class Table:
    """One table of the source. lnd, bronze and dq are the contents of its config files."""
    row: int
    status: str
    entity: str  # the name of the table in every layer
    lnd: dict
    bronze: dict
    dq: dict | None  # None: the source keeps no versions, so there is nothing to compare Bronze with
    layers: tuple
    silver_model: str | None
    schedule: str | None
    cluster: str
    timeout_seconds: int


@dataclass(frozen=True)
class Workbook:
    settings: dict
    tables: tuple


class WorkbookError(ValueError):
    """Everything wrong with a workbook; problems: one line each."""

    def __init__(self, path, problems):
        super().__init__(f"{path}: {len(problems)} problem(s)\n" + "\n".join(problems))
        self.problems = problems


# The value of a filled cell as the config holds it; a ValueError says what the cell must be.

def _matching(pattern, what):
    def parse(value):
        if not isinstance(value, str) or not re.fullmatch(pattern, value):
            raise ValueError(f"must be {what}, not {value!r}")
        return value
    return parse


NAME = r"[a-z_][a-z0-9_]*"
_name = _matching(NAME, "a name in snake_case")
_text = _matching(r".+", "text")


def _items(value):
    """The items of a comma separated list; the comma of decimal(38,10) separates nothing."""
    items = [item.strip() for item in re.split(r",(?![^()]*\))", _text(value))]
    if "" in items:
        raise ValueError(f"has an empty item between commas: {value!r}")
    return items


def _no_duplicates(names):
    duplicates = sorted({name for name in names if names.count(name) > 1})
    if duplicates:
        raise ValueError(f"names {duplicates} more than once")
    return names


def _columns(value):
    return _no_duplicates([_name(item) for item in _items(value)])


def _version_key(value):
    columns = _columns(value)
    return columns[0] if len(columns) == 1 else columns


def _casts(value):
    pairs = [[part.strip() for part in item.partition(":")[::2]] for item in _items(value)]
    for column, kind in pairs:
        _name(column)
        _matching(r"[a-z_]+(\(\d+(, ?\d+)?\))?", f"column: type, with a type for {column}")(kind)
    _no_duplicates([column for column, _ in pairs])
    return dict(pairs)


def _layers(value):
    layers = tuple(_items(value))
    if layers not in (("lnd",), ("lnd", "bronze")):
        raise ValueError(f"must be 'lnd' or 'lnd, bronze', not {value!r}")
    return layers


def _timestamp(value):
    if isinstance(value, datetime):  # Excel turns a typed timestamp into a date of its own
        return value.isoformat(sep=" ", timespec="milliseconds")
    _matching(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{3}", "YYYY-MM-DD HH:MM:SS.fff")(value)
    try:
        datetime.fromisoformat(value)
    except ValueError:
        raise ValueError(f"is no valid time: {value!r}") from None
    return value


def _timezone(value):
    try:
        ZoneInfo(_text(value))
    except (OSError, ValueError, LookupError):  # ZoneInfoNotFoundError is a KeyError
        raise ValueError(f"must be a time zone such as UTC or Europe/London, not {value!r}") from None
    return value


def _cron(value):
    fields = _text(value).split()
    if len(fields) not in (6, 7) or (fields[3] == "?") == (fields[5] == "?"):
        raise ValueError(f"must be a Quartz cron of 6 or 7 fields with ? for one of the day fields, not {value!r}")
    return value


def _whole(minimum):
    def parse(value):
        if isinstance(value, bool) or not isinstance(value, (int, float)) or value != int(value) or value < minimum:
            raise ValueError(f"must be a whole number, {minimum} or more, not {value!r}")
        return int(value)
    return parse


# The columns of the sheet tables and the settings of the sheet settings, each with its parser. None: not read.
COLUMNS = {
    "_status": _matching("|".join(GENERATED + IGNORED), "one of " + ", ".join(GENERATED + IGNORED)),
    "source_table": _matching(r"[A-Za-z_]\w*\.[A-Za-z_]\w*", "SCHEMA.TABLE"),
    "entity": None,  # a formula for the reader of the sheet; the loader has the rule (layer_table_name)
    "load_type": _text,
    "source_timezone": _timezone,
    "business_keys": _columns,
    "version_key": _version_key,
    "version_start": _name,
    "version_end": _name,
    "version_open_end": _timestamp,
    "initial_from": _timestamp,
    "lag_minutes": _whole(0),
    "overlap_minutes": _whole(0),
    "chunk_days": _whole(1),
    "dq_null_key_part_columns": _columns,
    "dq_window_column": _name,
    "dq_window_days": _whole(1),
    "dq_sample_rows": _whole(1),
    "ignore_changes_in": _columns,
    "casts": _casts,
    "schedule": _cron,
    "notes": None,
    "silver_model": _matching(rf"{NAME}\.{NAME}", "schema.model"),
    "layers": _layers,
    "cluster": _matching(r"\w+", "the name of a cluster variable"),
    "timeout_seconds": _whole(1),
    "dq_diff_days": _whole(1),
}
SETTINGS = {
    "source": _name,
    "loader": _name,
    "connector": _matching(r"\w+\.json", "a file name such as snowflake_spark.json"),
    "schedule_timezone": _timezone,
    "default_cluster": COLUMNS["cluster"],
    "default_timeout_seconds": _whole(1),
}


def _problem(cells, message):
    """'sheet tables, row 4, column load_type (D4): ...'; cells: the cell of every column or setting it is about."""
    first = next(iter(cells.values()))
    kind = "setting" if first.parent.title == "settings" else "column"
    names = ", ".join(f"{name} ({cell.coordinate})" for name, cell in cells.items())
    return f"sheet {first.parent.title}, row {first.row}, {kind}{'s' * (len(cells) > 1)} {names}: {message}"


def _value(cell):
    """The value of a cell without the spaces around it; None: empty."""
    value = cell.value.strip() if isinstance(cell.value, str) else cell.value
    return None if value == "" else value


def _read_cells(cells, parsers, problems):
    """{name: value} of the filled cells of a row or of the settings."""
    values = {}
    for name, cell in cells.items():
        value = _value(cell)
        if parsers[name] is None or value is None:
            continue
        try:
            if cell.data_type == "f":
                raise ValueError("must be a value, not a formula")
            values[name] = parsers[name](value)
        except ValueError as error:
            problems.append(_problem({name: cell}, error))
    return values


def _named_cells(pairs, known, sheet, problems):
    """{name: cell} of the (name cell, cell) pairs: every known name once and no other."""
    cells = {}
    for name, cell in pairs:
        if name.value is None:
            continue
        if name.value not in known or name.value in cells:
            what = "repeated" if name.value in cells else "unknown"
            problems.append(f"sheet {sheet.title}, row {name.row}, {name.coordinate}: {what} name {name.value!r}")
        else:
            cells[name.value] = cell
    problems += [f"sheet {sheet.title}: {name} is missing" for name in known if name not in cells]
    return cells


def _table(row, values, settings):
    """The Table of a row; a ConfigError names the columns that break a rule."""
    missing = [name for name in ("source_table", "layers") if name not in values]
    if missing:
        raise ConfigError("is required", missing)

    def given(*names):
        return {name: values[name] for name in names if name in values}

    entity = layer_table_name(values["source_table"])
    lnd_table, bronze_table = (f"{layer}_{settings['source']}.{entity}" for layer in ("lnd", "bronze"))
    ignored = {"ignore_changes_in": values.get("ignore_changes_in", [])}
    lnd = {
        "loader": settings["loader"], **given("load_type", "source_table"),
        "target_table": lnd_table, "dataset": lnd_table,
        **given("source_timezone", "business_keys", "version_key", "version_start", "version_end", "version_open_end",
                "initial_from", "lag_minutes", "overlap_minutes", "chunk_days"),
        **ignored,
    }
    bronze = {"source_table": lnd_table, "target_table": bronze_table, **given("business_keys"),
              "casts": values.get("casts", {}), **ignored}
    check_load_config(lnd, "lnd")
    check_load_config(bronze, "bronze")

    dq = {name.removeprefix("dq_"): value for name, value in values.items() if name.startswith("dq_")}
    if dq.get("sample_rows") == SAMPLE_ROWS:  # the default is not written into dqx.json
        del dq["sample_rows"]
    if dq or "version_key" in lnd:
        validate(with_dq_config(dq_config(lnd, bronze), dq))
    else:
        dq = None

    if "bronze" in values["layers"] and dq is None:
        raise ConfigError("Bronze is built from the versions of the source: load_type delta, or full_reload with "
                          "version_key", ["load_type", "layers"])
    if "silver_model" in values and "bronze" not in values["layers"]:
        raise ConfigError("a Silver model needs the layer bronze", ["silver_model", "layers"])
    return Table(
        row=row, status=values["_status"], entity=entity, lnd=lnd, bronze=bronze, dq=dq, layers=values["layers"],
        silver_model=values.get("silver_model"), schedule=values.get("schedule"),
        cluster=values.get("cluster", settings["default_cluster"]),
        timeout_seconds=values.get("timeout_seconds", settings["default_timeout_seconds"]),
    )


def read_workbook(path):
    """The settings and the tables to generate; a WorkbookError lists everything that is wrong."""
    book = openpyxl.load_workbook(path)
    problems = [f"sheet {name} is missing" for name in ("settings", "tables") if name not in book.sheetnames]
    if problems:
        raise WorkbookError(path, problems)

    sheet = book["settings"]
    cells = _named_cells(sheet.iter_rows(min_row=2, max_col=2), SETTINGS, sheet, problems)
    settings = _read_cells(cells, SETTINGS, problems)
    problems += [_problem({name: cell}, "is required") for name, cell in cells.items() if _value(cell) is None]
    sheet = book["tables"]
    header = _named_cells(((cell, cell) for cell in sheet[1]), COLUMNS, sheet, problems)
    if problems:  # without the settings and the header no row can be read
        raise WorkbookError(path, problems)

    tables, rows = [], {}
    for row in range(2, sheet.max_row + 1):
        cells = {name: sheet.cell(row, cell.column) for name, cell in header.items()}
        status = _value(cells["_status"])
        if status in IGNORED:
            continue
        if status is None:
            if _value(cells["source_table"]) is not None:
                problems.append(_problem({"_status": cells["_status"]}, "is required"))
            continue
        found = len(problems)
        values = _read_cells(cells, COLUMNS, problems)
        if len(problems) > found:  # a wrong cell would only be reported again as a missing key
            continue
        try:
            table = _table(row, values, settings)
        except ConfigError as error:
            problems.append(_problem({name: cells[name] for name in error.keys}, error))
            continue
        if table.entity in rows:
            problems.append(_problem({"source_table": cells["source_table"]},
                                     f"{values['source_table']} is in row {rows[table.entity]} too"))
        rows.setdefault(table.entity, row)
        tables.append(table)
    if problems:
        raise WorkbookError(path, problems)
    return Workbook(settings, tuple(tables))
