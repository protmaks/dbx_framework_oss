"""Copies a file into a Unity Catalog Volume."""
from pathlib import Path

from dbx_framework import volume_functions


def _target(config, file_name):
    folder = str(config.get("volume_folder") or "").strip()
    if not folder:
        raise ValueError("Volume distribution has no volume_folder")
    return volume_functions.volume_target(folder, file_name, config.get("source_table"), config.get("display_name"))


class Volume:
    def describe(self, config):
        """Check the config and return the columns of the distribution log known before the delivery."""
        return {"volume_path": str(_target(config, "file").parent)}

    def deliver(self, path, config, *, secret=None):
        """Copy the file into the Volume; one attempt, the caller repeats it when is_transient(exc).

        config: volume_folder (/Volumes/...), and source_table and display_name of the distribution, which name the
        folders below it. secret is not used: the job identity needs WRITE VOLUME.
        Returns the columns to record in the distribution log.
        """
        volume_functions.copy_file(path, _target(config, Path(path).name))
        return self.describe(config)

    def is_transient(self, exc):
        return volume_functions.is_transient(exc)


def create(settings, registry):
    return Volume()
