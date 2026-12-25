"""Exports tables to .xlsx or .csv files."""
from dbx_framework.excel_functions import write_tables


class ExcelExport:
    def export(self, tables, path, *, spark=None):
        """Write (table, sheet) pairs to path, .xlsx or .csv by its extension.

        Returns the data rows written per table, header excluded.
        """
        counts = []
        write_tables(tables, path, spark=spark, row_counts=counts)
        return counts


def create(settings, registry):
    return ExcelExport()
