"""Import Excel files and export Spark tables to Excel or CSV.

The conversion to pandas collects data on the driver; use these helpers for
reports that fit in driver memory.
"""

import importlib
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import warnings

OPENPYXL = "openpyxl>=3.1,<4"


def _ensure_openpyxl():
    """Install openpyxl into the running Python when it is missing (classic DBR has pandas but not openpyxl).

    Called on the first .xlsx read or write, not on import, so CSV-only jobs install nothing.
    """
    try:
        import openpyxl  # noqa: F401
        return
    except ImportError:
        pass
    subprocess.run([sys.executable, "-m", "pip", "install", "--quiet", OPENPYXL], check=True)
    importlib.invalidate_caches()
    import openpyxl  # noqa: F401


def _spark_session(spark):
    if spark is not None:
        return spark
    from pyspark.sql import SparkSession

    session = SparkSession.getActiveSession()
    if session is None:
        raise RuntimeError("Pass spark= or start an active Spark session")
    return session


def write_tables(tables, save_path, *, spark=None, row_counts=None):
    """Write (table, sheet) pairs to one .xlsx or .csv file and return its path.

    Other sheets of an existing workbook are kept. A CSV file takes one table and ignores its sheet name.
    row_counts: optional list that gets the data rows written per table, header excluded.
    """
    import pandas as pd

    target = Path(save_path)
    suffix = target.suffix.lower()
    if suffix not in (".xlsx", ".csv"):
        raise ValueError("The save_path must end with .xlsx or .csv")
    if suffix == ".csv" and len(tables) != 1:
        raise ValueError("A CSV file can contain only one table")

    session = _spark_session(spark)
    # Volume and workspace files may not support openpyxl's random writes.
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_file = Path(temp_dir) / target.name
        counts = row_counts if row_counts is not None else []
        if suffix == ".csv":
            df = session.table(tables[0][0]).toPandas()
            df.to_csv(temp_file, index=False)
            counts.append(len(df))
        else:
            _ensure_openpyxl()
            if target.exists():
                shutil.copyfile(target, temp_file)
                writer_options = {"mode": "a", "if_sheet_exists": "replace"}
            else:
                writer_options = {"mode": "w"}
            with pd.ExcelWriter(temp_file, engine="openpyxl", **writer_options) as writer:
                for table, sheet in tables:
                    df = session.table(table).toPandas()
                    df.to_excel(writer, sheet_name=sheet, index=False)
                    counts.append(len(df))
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(temp_file, target)
    return str(target)


def export_table_to_excel(table, save_path, sheet_name="Sheet1", *, spark=None, row_counts=None):
    """Export a table to .xlsx or .csv; replace only the named Excel sheet.

    row_counts: optional list that gets the number of data rows written, header excluded.
    """
    return write_tables([(table, sheet_name)], save_path, spark=spark, row_counts=row_counts)


def add_mail_attachments(tables_dict, download_path=None, *, spark=None):
    """Export {table: 'file.xlsx:sheet'} and return paths for email attachments.

    A None filename uses the last part of the table name. Multiple tables can
    share a file using distinct sheet names. Temporary files remain available
    for the caller to attach and clean up after sending.
    """
    directory = Path(download_path) if download_path else Path(tempfile.mkdtemp(prefix="email_attachments_"))
    files = {}
    for table, filename in tables_dict.items():
        filename, _, sheet = (filename or table.split(".")[-1]).partition(":")
        if not filename.lower().endswith(".xlsx"):
            filename += ".xlsx"
        path = directory / filename
        files.setdefault(path, []).append((table, sheet or "Sheet1"))
    for path, tables in files.items():
        sheets = [sheet for _, sheet in tables]
        if len(set(sheets)) != len(sheets):
            raise ValueError(f"Duplicate sheet names for {path}")
    return [write_tables(tables, path, spark=spark) for path, tables in files.items()]


def import_excel_to_df(file_path, sheet_name, skiprows=0, use_null_for_empty=False, *, spark=None):
    """Read an Excel sheet as string columns into a Spark DataFrame.

    If the requested sheet is absent, use the first sheet as in the original
    notebook helper. Empty sheets produce an empty DataFrame, not a dummy row.
    """
    import pandas as pd
    from pyspark.sql.types import StringType, StructField, StructType

    if not Path(file_path).is_file():
        raise FileNotFoundError(f"Excel file not found: {file_path}")
    _ensure_openpyxl()
    with pd.ExcelFile(file_path) as workbook:
        if sheet_name not in workbook.sheet_names:
            if not workbook.sheet_names:
                raise ValueError("No sheets found in the Excel file")
            warnings.warn(f"Sheet {sheet_name!r} not found; using {workbook.sheet_names[0]!r}", stacklevel=2)
            sheet_name = workbook.sheet_names[0]
        df = pd.read_excel(workbook, sheet_name=sheet_name, skiprows=skiprows,
                           na_values=["nan", "N/A", ""], keep_default_na=False, dtype=str)

    if len(df.columns) == 0:
        df = pd.DataFrame(columns=["EMPTY_DATA"])
    df.columns = [str(col).translate(str.maketrans("", "", "#/$() ")).upper() for col in df.columns]
    if len(set(df.columns)) != len(df.columns) or any(not name for name in df.columns):
        raise ValueError("Excel column names must be nonempty and unique after normalization")
    df = df.astype(object).where(pd.notna(df), None if use_null_for_empty else "")
    schema = StructType([StructField(name, StringType(), True) for name in df.columns])
    return _spark_session(spark).createDataFrame(list(df.itertuples(index=False, name=None)), schema)
