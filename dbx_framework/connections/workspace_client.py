"""Databricks SDK WorkspaceClient for code running in a job task."""


def workspace_client():
    """Default SDK auth, or the host and token of the running task.

    On a cluster with a custom Docker image the default auth may find no credentials: the SDK does not detect the
    runtime there. The task's own context carries the workspace URL and a token for the run identity.
    """
    from databricks.sdk import WorkspaceClient

    try:
        return WorkspaceClient()
    except ValueError:
        from databricks.sdk.runtime import dbutils

        context = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
        return WorkspaceClient(host=context.apiUrl().get(), token=context.apiToken().get())
