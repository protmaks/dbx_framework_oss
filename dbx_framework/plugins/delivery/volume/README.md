# volume

Copies a file into a Unity Catalog Volume. Kind: `delivery`. It does not depend on how the file was made.

## Settings

The plugin has no settings of its own. It reads these keys of the config it is called with:

| Key | Required | Meaning |
|---|---|---|
| `volume_folder` | yes | folder in a Volume, `/Volumes/<catalog>/<schema>/<volume>/...` |
| `source_table` | no | `<schema>.<table>`, two folders below `volume_folder` |
| `display_name` | no | one more folder below them |

## Use

```python
from dbx_framework.core.plugins import load_plugins

channel = load_plugins("dev").get("volume", "delivery")
result = channel.deliver(
    "/tmp/daily_sales.csv",
    {
        "volume_folder": "/Volumes/dev/dbx_framework/distribution",
        "source_table": "gold_sales.daily_sales", "display_name": "Daily sales",
    },
)
print(result["volume_path"])  # .../distribution/gold_sales/daily_sales/Daily sales
```

- The copy is written as `<name>.part` and renamed when complete. A file of the same name is replaced.
- A file that is in that folder already is not copied again.
- `deliver` makes one attempt. `is_transient(exc)` says whether a failed one is worth repeating: yes for an I/O error,
  no for a wrong path or a missing permission.
- The identity of the job needs `WRITE VOLUME`.

The file is copied by `copy_file` in `dbx_framework/volume_functions.py`.
