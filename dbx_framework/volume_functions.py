"""Copy report files into a Unity Catalog Volume (/Volumes/<catalog>/<schema>/<volume>/...)."""
import os
from pathlib import Path
import shutil


def volume_target(folder, file_name, source_table=None, display_name=None):
    """folder/<schema>/<table>/<display_name>/<file_name>; a part that is not set is left out."""
    parts = [*(source_table.split(".") if source_table else []), *([display_name] if display_name else [])]
    return Path(folder).joinpath(*parts, file_name)


def copy_file(local_path, target):
    """Copy local_path to target, creating its folder. A file that is the target already is left as it is.

    The copy is written as <name>.part and renamed, so a reader of the folder never sees a partial file; an existing
    file of the same name is replaced.
    """
    local, target = Path(local_path), Path(target)
    if target.exists() and target.resolve() == local.resolve():
        return
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_name(target.name + ".part")
    shutil.copyfile(local, partial)
    os.replace(partial, target)


def is_transient(exc):
    """Volume I/O errors other than a wrong path or missing permission (they repeat on every attempt)."""
    permanent = (PermissionError, FileNotFoundError, IsADirectoryError, NotADirectoryError)
    return isinstance(exc, OSError) and not isinstance(exc, permanent)
