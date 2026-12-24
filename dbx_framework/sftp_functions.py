"""SFTP upload of report files (paramiko).

paramiko must be installed in the compute environment (cluster or job library) if the runtime does not include it.
The host key of the server is always verified: pass it (a secret, the "<type> <base64>" part of a known_hosts line,
e.g. from `ssh-keyscan -p <port> <host>`) or have the host in the system known_hosts.
"""
import io
from pathlib import Path, PurePosixPath


def _private_key(text, passphrase):
    import paramiko

    errors = []
    for key_class in (paramiko.Ed25519Key, paramiko.ECDSAKey, paramiko.RSAKey):
        try:
            return key_class.from_private_key(io.StringIO(text), password=passphrase)
        except paramiko.SSHException as exc:
            errors.append(f"{key_class.__name__}: {exc}")
    raise ValueError("Unsupported or invalid private key: " + "; ".join(errors))


def _client(host, port, username, password, private_key, private_key_passphrase, host_key, timeout):
    import paramiko
    from paramiko.hostkeys import HostKeyEntry

    if (password is None) == (private_key is None):
        raise ValueError("Provide either an SFTP password or a private key")
    client = paramiko.SSHClient()
    # An unknown host key is never accepted: a spoofed server would receive the file.
    client.set_missing_host_key_policy(paramiko.RejectPolicy())
    if host_key:
        name = host if int(port) == 22 else f"[{host}]:{port}"
        entry = HostKeyEntry.from_line(f"{name} {host_key.strip()}")
        if entry is None:
            raise ValueError("host_key must be '<key type> <base64 key>' as in a known_hosts line")
        client.get_host_keys().add(name, entry.key.get_name(), entry.key)
    else:
        client.load_system_host_keys()
    pkey = _private_key(private_key, private_key_passphrase) if private_key else None
    client.connect(host, port=int(port), username=username, password=password, pkey=pkey, timeout=timeout,
                   banner_timeout=timeout, auth_timeout=timeout, look_for_keys=False, allow_agent=False)
    return client


def upload_sftp(local_path, remote_dir, *, host, username, port=22, password=None, private_key=None,
                private_key_passphrase=None, host_key=None, timeout=30):
    """Upload local_path into remote_dir under its own name and return the remote path.

    The file is written as <name>.part and renamed when complete, so the receiver never picks up a partial file;
    an existing file of the same name is replaced. Authenticate with password or private_key (key text).
    """
    local = Path(local_path)
    remote = str(PurePosixPath(remote_dir) / local.name)
    partial = remote + ".part"
    with _client(host, port, username, password, private_key, private_key_passphrase, host_key, timeout) as client:
        with client.open_sftp() as sftp:
            sftp.put(str(local), partial, confirm=True)  # confirm: the remote size is checked
            try:
                sftp.posix_rename(partial, remote)
            except IOError:  # the server has no posix-rename extension: plain rename does not overwrite
                try:
                    sftp.remove(remote)
                except IOError:
                    pass
                sftp.rename(partial, remote)
    return remote


def is_transient(exc):
    """An upload worth retrying: connection refused, lost or timed out. Wrong credentials or host key, a missing
    folder or no permission fail the same way on every attempt."""
    try:
        import paramiko
    except ImportError:
        paramiko = None
    if paramiko is not None:
        if isinstance(exc, (paramiko.AuthenticationException, paramiko.BadHostKeyException)):
            return False
        if isinstance(exc, paramiko.SSHException):
            # RejectPolicy raises a plain SSHException for an unknown host key: not a network problem.
            return "known_hosts" not in str(exc)
    return isinstance(exc, (ConnectionError, TimeoutError, EOFError))
