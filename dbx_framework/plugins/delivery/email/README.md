# email

Delivers a file as an email attachment. Kind: `delivery`. It does not depend on how the file was made.

## Settings

`config/<env>/email.json`, set by every environment for itself (it is rejected in `config/base`):

| Key | Required | Meaning |
|---|---|---|
| `smtp_server`, `smtp_port` | yes | mail server of the environment |
| `starttls`, `use_ssl` | yes | encryption, at most one of them `true` |
| `secret_scope`, `username_secret`, `password_secret` | no | names of the secrets with the login; set all three or none |

## Use

```python
from dbx_framework.core.plugins import load_plugins

channel = load_plugins("dev").get("email", "delivery")
result = channel.deliver(
    "/tmp/daily_sales.xlsx",
    {
        "sender": "reports@example.com", "to": ["recipient@example.com"], "cc": [],
        "subject": "Daily sales", "body": "<p>See the attached file.</p>",
    },
    secret=lambda scope, key: dbutils.secrets.get(scope=scope, key=key),
)
print(result["message_id"])
```

- The second argument is the config of the distribution. Its keys win over the settings of the environment.
- With a `title` the body gets a heading, and below it the `report_date` when it is given.
- `deliver` makes one attempt. `is_transient(exc)` says whether a failed one is worth repeating: yes when the server is
  unreachable or answers 4xx, no for a refused recipient or a wrong login.
- `secret` is needed only for a mail server with a login.

The message is sent by `send_email_message` in `dbx_framework/emailing_functions.py`.
