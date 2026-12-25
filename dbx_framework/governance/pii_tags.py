"""The tag pii of the columns of the Bronze tables, from the decisions of their data owners (<table>.pii.json).

The policy mask_pii (dbx_framework/governance/policies.py) masks a column by this tag, so the tag has to be there before the
data:
  tag_columns()   called by the loads of one table before they write: a new table or column is empty at that moment
  tag_tables()    called by the deploy for every table: a decision that changed works without waiting for a load
Only values that differ are set. A column that is NEW keeps the tag it has.

In Bronze the file is the only place of the tag: a table file <table>.sql that sets it too is an error, as the two could
differ and every deploy would change the tag twice.
"""
from dbx_framework.core import layout
from dbx_framework.ddl.columns import file_of, parse, read_actual
from dbx_framework.governance import pii_file
from dbx_framework.governance.pii_file import TAG
from dbx_framework.observability import log


def _set(spark, table, column, value):
    column = column.replace("`", "``")
    spark.sql(f"ALTER TABLE {table} ALTER COLUMN `{column}` SET TAGS ('{TAG}' = '{value}')")


def _differing(columns, tags, actual):
    """[(column, value)] of the columns whose tag is not the one of the file; actual: the Actual of the table or None."""
    def current(column):
        # A column just added may be missing in information_schema: then it is tagged, not skipped.
        known = actual.columns.get(column.lower()) if actual else None
        return known.tags.get(TAG) if known else None

    return [(column, tags[column.lower()]) for column in columns
            if column.lower() in tags and current(column) != tags[column.lower()]]


def tag_columns(spark, catalog, name, columns, root):
    """Tag the columns of <schema>.<table>, which exists; columns: those the load is about to write."""
    file = pii_file.read(name, root)
    changes = _differing(columns, file.tags, read_actual(spark, catalog, [name]).get(name))
    for column, value in changes:
        _set(spark, f"{catalog}.{name}", column, value)
    if changes:
        log(f"{catalog}.{name}: tag {TAG} set on {len(changes)} columns")


def _tagged_in_table_file(name, root):
    path = file_of(name, root)
    return [column.name for column in parse(path).columns if TAG in column.tags] if path.is_file() else []


def tag_tables(spark, catalog, root):
    """Tag every Bronze table that has a file and exists. A wrong file does not stop the others, the deploy fails at the
    end with all of them."""
    names = [f"{path.parent.parent.name}.{path.parent.name}" for path in layout.object_files(root, pii_file.SUFFIX)]
    actual, errors = read_actual(spark, catalog, names), []
    for name in names:
        try:
            twice = _tagged_in_table_file(name, root)
            if twice:
                raise ValueError(f"the tag {TAG} of {twice} is set in the table file too: remove it there")
            tags = pii_file.read(name, root).tags
        except ValueError as error:
            errors.append(f"{name}: {error}")
            continue
        if name not in actual:
            continue  # its first load creates and tags it
        changes = _differing([column.name for column in actual[name].columns.values()], tags, actual[name])
        for column, value in changes:
            _set(spark, f"{catalog}.{name}", column, value)
        log(f"{catalog}.{name}: tag {TAG} {f'set on {len(changes)} columns' if changes else 'unchanged'}")
    if errors:
        raise ValueError("Classification of Bronze columns failed:\n" + "\n".join(errors))
