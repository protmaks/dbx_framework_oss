"""Lets only classified columns into Bronze, masks personal data and filters rows with the code of dbx_framework/governance."""
from dbx_framework.governance import pii_file, pii_tags, policies


class Governance:
    def __init__(self, settings):
        self.settings = policies.checked_settings(settings)

    def classified_columns(self, dataset, root=pii_file.ROOT):
        """The lower case names of the columns that may go to the Bronze table dataset, <schema>.<table>: those its data
        owner classified in <table>.pii.json. Without that file it raises."""
        return pii_file.classified_columns(dataset, root)

    def tag_columns(self, spark, catalog, dataset, columns, root=pii_file.ROOT):
        """Give the columns of the existing Bronze table dataset their tag pii. A load calls it before it writes them, so
        personal data is masked from its first row."""
        pii_tags.tag_columns(spark, catalog, dataset, columns, root)

    def tag_tables(self, spark, catalog, root=pii_file.ROOT):
        """The same for every Bronze table that exists. The deploy calls it after the table files."""
        pii_tags.tag_tables(spark, catalog, root)

    def protect(self, spark, catalog, owner):
        """Create the access policies. The deploy calls it before the tables get their tags."""
        policies.protect(spark, catalog, self.settings, owner)

    def check_access(self, spark, catalog, owner):
        """Set up Data Classification and fail when data can be read around the policies. The deploy calls it last."""
        if not any(part.get("enabled") for part in self.settings.values()):
            return
        from dbx_framework.connections.workspace_client import workspace_client
        from dbx_framework.governance import classification

        api = workspace_client().api_client
        classification.configure(api, catalog, self.settings["classification"])
        policies.check_paths(spark, api, catalog, self.settings, owner)


def create(settings, registry):
    return Governance(settings)
