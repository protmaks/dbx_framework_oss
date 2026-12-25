# Shared functions

[Documentation](../README.md) / Shared functions

Reusable Python modules live in [`dbx_framework/`](../../dbx_framework/) and are synced by the
Databricks bundle. Guides:

- [Architecture](architecture.md): how the data goes from a source to a sent file, and why it works this way.
- [Onboarding a source table](onboarding/README.md): find the keys, fill in the workbook, create the files and jobs.
- [Excel and CSV](excel.md): save a Spark table or load an Excel sheet.
- [Email](email.md): create HTML content, prepare attachments and send a message.
- [Distribution log](distribution.md): deliver a file by email, SFTP or to a Volume and log it.
- [Personal data and access](governance.md): classify the columns of Bronze, mask columns, filter rows.
- [Settings](settings.md): servers, accounts and recipients per environment.
- [Plugins](plugins.md): add an optional part of the framework as a folder.
- [Complete report example](email_excel.md): use both modules in one notebook.

## Import from a notebook

The bundle root (the directory containing `dbx_framework/`) must be on Python's import
path. For a deployed notebook at `catalog/<layer>/<schema>/<object>/<notebook>.py`
(`<layer>` is a layer folder such as `03_silver`), this follows the same convention
as the existing catalog notebooks:

```python
import os
import sys

# Path relative to the notebook's working directory; adjust for other locations.
sys.path.insert(0, os.path.abspath("../../../.."))

from dbx_framework.excel_functions import export_table_to_excel
from dbx_framework.emailing_functions import send_email_message
```

If the bundle root is already on `sys.path`, the two `from dbx_framework...` lines are
sufficient. For a notebook elsewhere, replace `../../../..` with the actual path to
the deployed bundle root (the directory that contains `dbx_framework/`). The bundle
syncs the modules, but the documentation itself is excluded from deployment.

Excel operations require `pandas` and `openpyxl` in the compute environment.
`excel_functions` installs `openpyxl` with pip on the first `.xlsx` read or write
when the runtime lacks it (classic DBR); nothing is installed on import or for CSV
files. Exporting tables and rendering
Spark DataFrames as HTML collect data on the driver; use data that fits in memory.
