# Excel and CSV

[Documentation](../README.md) / [Shared functions](README.md) / Excel and CSV

The examples assume a Databricks notebook with `spark` available, an existing
Unity Catalog Volume, and access to the named tables. Replace the sample catalog,
schema, table and Volume paths for your environment. See
[imports and dependencies](README.md#import-from-a-notebook) first.

## Export a table

```python
from dbx_framework.excel_functions import export_table_to_excel

path = export_table_to_excel(
    table="dev.gold_sales.daily_sales",
    save_path="/Volumes/dev/reports/files/daily_sales.xlsx",
    sheet_name="Sales",
    spark=spark,
)
print(path)
```

The returned value is the file path. For an existing workbook, the named sheet
is replaced and other sheets are kept. Call again with a different sheet name to
add another table. A `.csv` path writes CSV instead; `sheet_name` is not used.

```python
export_table_to_excel(
    table="dev.gold_sales.daily_sales",
    save_path="/Volumes/dev/reports/files/daily_sales.csv",
    spark=spark,
)
```

`write_tables` writes several tables to one workbook, each to its own sheet:

```python
from dbx_framework.excel_functions import write_tables

write_tables(
    [
        ("dev.gold_sales.daily_sales", "Sales"),
        ("dev.silver_sales.sales_order", "Orders"),
    ],
    "/Volumes/dev/reports/files/report.xlsx",
    spark=spark,
)
```

The same export is available as the plugin `excel_export` ([Plugins](plugins.md)).

## Read an Excel sheet

```python
from dbx_framework.excel_functions import import_excel_to_df

sales = import_excel_to_df(
    file_path="/Volumes/dev/reports/files/daily_sales.xlsx",
    sheet_name="Sales",
    skiprows=0,
    use_null_for_empty=True,
    spark=spark,
)
display(sales)
```

Values are read as strings. Column names are uppercased after removing `#`, `/`,
`$`, parentheses and spaces; names must remain nonempty and unique. Missing
values become empty strings by default or null with `use_null_for_empty=True`.
If the requested sheet is absent, the first sheet is used with a warning. A
sheet without rows produces an empty DataFrame. `spark` may be omitted when a
Spark session is active.
