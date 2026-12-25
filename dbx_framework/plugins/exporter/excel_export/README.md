# excel_export

Exports tables to `.xlsx` or `.csv`. Kind: `exporter`. It has no settings: the extension of the path selects the
format.

```python
from dbx_framework.core.plugins import load_plugins

exporter = load_plugins("dev").get("excel_export", "exporter")
rows = exporter.export(
    [("dev.gold_sales.daily_sales", "Sales")], "/tmp/daily_sales.xlsx", spark=spark,
)
```

- `tables` is a list of (table, sheet) pairs. A `.csv` file takes one table and ignores the sheet name.
- The result is a list with the data rows written per table, header excluded.
- In an existing workbook the named sheets are replaced, the other sheets are kept.
- The data is collected on the driver, so it must fit in its memory.

The files are written by `write_tables` in `dbx_framework/excel_functions.py`.
