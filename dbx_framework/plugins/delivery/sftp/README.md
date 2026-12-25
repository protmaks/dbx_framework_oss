# sftp

Uploads a file to an SFTP server. Kind: `delivery`. It does not depend on how the file was made.

## Settings

The plugin has no settings of its own: every recipient has another server. The server belongs to the distribution,
`config/<env>/distributions/<name>.json`, and every environment sets it for itself:

| Key | Required | Meaning |
|---|---|---|
| `host`, `username`, `remote_dir` | yes | server, account and folder of the recipient |
| `port` | no | 22 by default |
| `secret_scope`, `password_secret` | yes | names of the secret with the password |
| `host_key_secret` | yes | name of the secret with the host key of the server, `<type> <base64>` |

The host key is the part after the host name in the output of `ssh-keyscan -p <port> <host>`. Confirm it with the
recipient before it goes to the secret scope.

## Use

```python
from dbx_framework.core.plugins import load_plugins

channel = load_plugins("dev").get("sftp", "delivery")
channel.deliver(
    "/tmp/daily_sales.csv",
    {
        "host": "sftp.example.com", "port": 22, "username": "reports", "remote_dir": "/outbound",
        "secret_scope": "sftp", "password_secret": "password", "host_key_secret": "host_key",
    },
    secret=lambda scope, key: dbutils.secrets.get(scope=scope, key=key),
)
```

- The file is uploaded as `<name>.part` and renamed when complete. A file of the same name is replaced.
- A server with another host key is rejected and the file is not sent.
- `deliver` makes one attempt. `is_transient(exc)` says whether a failed one is worth repeating: yes for a refused, lost
  or timed out connection, no for a wrong password or host key.

The file is uploaded by `upload_sftp` in `dbx_framework/sftp_functions.py`, which needs `paramiko`.
