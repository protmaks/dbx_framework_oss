"""What the owner of the data decided about every column of a Bronze table: <object>/<object>.pii.json.

  {
    "owner": "sales_data_owner",
    "approved_on": "2026-12-25",
    "columns": [
      {"name": "order_id", "status": "not_personal"},
      {"name": "entered_by", "status": "personal_name"},
      {"name": "zip_code", "status": "NEW"}
    ]
  }

  owner         who answers for the decisions about this table
  approved_on   the day of the last decision; null until the first one
  status        NEW: not decided yet; not_personal; personal_<kind>: personal data, with a kind of KINDS

The list is made by the command below and not by hand: the owner of the data only fills in the lines with the status NEW.
A column is decided once, for every environment. The command adds columns that came later at the end, as NEW, and never
changes or removes a line: a decision stays also when the source drops the column.

  python -m dbx_framework.governance.pii_file --owner sales_data_owner          all Bronze tables
  python -m dbx_framework.governance.pii_file bronze_demo.shop__orders_hist     one; its file already names the owner
  ... --check                                                                   write nothing, fail if a column is missing

The columns come from the "contract" of the Bronze config, or without one from the table file <object>.sql.
"""
import argparse
from dataclasses import dataclass
from datetime import date
import json
from pathlib import Path
import sys

from dbx_framework.core import layout


ROOT = Path(__file__).resolve().parents[2]
SUFFIX = ".pii.json"
TAG = "pii"        # the tag of a column that the policies follow
NOT_PII = "none"   # its value when the column is no personal data
# The values the governed tag pii takes, next to NOT_PII (docs/dbx_framework/governance.md).
KINDS = ("email", "phone", "name", "address", "national_id", "other")
NEW = "NEW"  # in capitals: it waits for the owner and has to catch the eye
# Status of a decided column: the value of its tag pii.
DECIDED = {"not_personal": NOT_PII, **{f"personal_{kind}": kind for kind in KINDS}}
KEYS = ("name", "status")


@dataclass(frozen=True)
class PiiFile:
    owner: str
    approved_on: str = None
    columns: tuple = ()   # the lines, in the order of the file: dicts with KEYS

    @property
    def tags(self):
        """{lower case column name: value of its tag pii} of the columns somebody decided on."""
        return {c["name"].lower(): DECIDED[c["status"]] for c in self.columns if c["status"] != NEW}

    def with_columns(self, columns):
        """The file with a line at the end for each of columns it does not have."""
        known = {c["name"].lower() for c in self.columns}
        added = [{"name": column, "status": NEW} for column in columns if column.lower() not in known]
        return PiiFile(self.owner, self.approved_on, (*self.columns, *added))

    def text(self):
        lines = ",\n".join("    " + json.dumps({key: c[key] for key in KEYS}, ensure_ascii=False) for c in self.columns)
        return (f'{{\n  "owner": {json.dumps(self.owner, ensure_ascii=False)},\n'
                f'  "approved_on": {json.dumps(self.approved_on)},\n  "columns": [\n{lines}\n  ]\n}}\n')


def _is_name(value):
    return isinstance(value, str) and bool(value.strip())


def _is_day(value):
    try:
        return bool(date.fromisoformat(value))
    except (TypeError, ValueError):
        return False


def _problem(column):
    """What is wrong with the line of a column, None when nothing is."""
    statuses = (NEW, *DECIDED)
    return None if column["status"] in statuses else f"status is one of {', '.join(statuses)}, not {column['status']!r}"


def parse(text):
    """The PiiFile in text; ValueError names every wrong line."""
    data = json.loads(text)
    if (not isinstance(data, dict) or set(data) != {"owner", "approved_on", "columns"}
            or not isinstance(data["columns"], list)):
        raise ValueError("the file is an object with owner, approved_on and the list columns")
    if not _is_name(data["owner"]):
        raise ValueError("owner is empty: name who answers for the table")
    approved_on = data["approved_on"]
    if approved_on is not None and not _is_day(approved_on):
        raise ValueError(f"approved_on is a day like 2026-12-25, not {approved_on!r}")
    problems, seen = [], set()
    for number, column in enumerate(data["columns"], 1):
        if not isinstance(column, dict) or set(column) != set(KEYS) or not _is_name(column["name"]):
            problems.append(f"column {number}: the keys are {', '.join(KEYS)}, all of them and no other")
            continue
        problem = "it is in the list twice" if column["name"].lower() in seen else _problem(column)
        seen.add(column["name"].lower())
        if problem:
            problems.append(f"{column['name']}: {problem}")
    if problems:
        raise ValueError("; ".join(problems))
    if approved_on is None and any(column["status"] != NEW for column in data["columns"]):
        raise ValueError("approved_on is empty although columns are classified: write the day of the decision")
    return PiiFile(data["owner"], approved_on, tuple(data["columns"]))


def read(name, root):
    """The PiiFile of <schema>.<object>; None when there is none yet."""
    path = Path(layout.object_file(name, root, SUFFIX))
    if not path.is_file():
        return None
    try:
        return parse(path.read_text(encoding="utf-8"))
    except ValueError as exc:  # json.JSONDecodeError is one too
        raise ValueError(f"{path.name}: {exc}") from exc


def classified_columns(name, root):
    """The lower case names of the columns of <schema>.<object> its owner decided on: only these go to Bronze."""
    file = read(name, root)
    if file is None:
        raise ValueError(f"{name} has no file {name.split('.')[-1]}{SUFFIX}, so nobody decided which of its columns are "
                         f"personal data. Create it with python -m dbx_framework.governance.pii_file {name} --owner <owner>, "
                         f"let the owner classify the columns and deploy")
    return frozenset(file.tags)


# ---------- the command ----------

def source_columns(config_path):
    """The columns of a Bronze table that come from its source; None when the project does not list them."""
    from dbx_framework.ddl import columns

    config = json.loads(config_path.read_text(encoding="utf-8"))
    if "contract" in config:
        return [column["name"] for column in config["contract"]]
    table_file = config_path.with_suffix(".sql")
    if not table_file.is_file():
        return None
    return [c.name for c in columns.parse(table_file).columns if c.name not in columns.FRAMEWORK_COMMENTS]


def update(root, tables=(), owner=None, check=False):
    """Create or complete the files of the Bronze tables; returns the tables whose file lacked a column.

    With check nothing is written. A table without a file needs owner. Nothing is written when one of them is wrong.
    """
    configs = {f"{path.parent.parent.name}.{path.parent.name}": path for path in layout.object_files(root, ".json")
               if path.parent.parent.name.startswith("bronze_")}
    unknown = sorted(set(tables) - set(configs))
    if unknown:
        raise ValueError(f"no Bronze config of {unknown}")
    texts, messages = {}, []
    for name in tables or configs:
        columns, old = source_columns(configs[name]), read(name, root)
        if columns is None:
            messages.append(f"skipped {name}: no contract and no table file, so its columns are not known")
            continue
        if old is None and not owner:
            raise ValueError(f"{name} has no {SUFFIX} file yet: name the owner of its data with --owner")
        new = (old or PiiFile(owner)).with_columns(columns)
        added = [c["name"] for c in new.columns[len(old.columns) if old else 0:]]
        if added:
            texts[name] = new.text()
        waiting = sum(c["status"] == NEW for c in new.columns)
        messages.append(f"{name}: {len(new.columns)} columns, {waiting} to classify"
                        + (f", added: {', '.join(added)}" if old and added else ", new file" if added else ""))
    print("\n".join(messages))
    if not check:
        for name, text in texts.items():
            Path(layout.object_file(name, root, SUFFIX)).write_text(text, encoding="utf-8", newline="\n")
    return list(texts)


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python -m dbx_framework.governance.pii_file",
                                     description="List the columns of the Bronze tables for their data owners.")
    parser.add_argument("tables", nargs="*", help="<schema>.<object>; all Bronze tables without it")
    parser.add_argument("--owner", help="owner of the data of the tables that have no file yet")
    parser.add_argument("--check", action="store_true", help="write nothing, exit code 1 when a column is missing")
    args = parser.parse_args(argv)
    try:
        differing = update(ROOT, args.tables, args.owner, args.check)
    except ValueError as error:
        print(error, file=sys.stderr)
        return 1
    return int(args.check and bool(differing))


if __name__ == "__main__":
    sys.exit(main())
