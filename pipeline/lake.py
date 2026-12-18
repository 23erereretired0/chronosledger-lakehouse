"""Where the lake lives: a local folder or ADLS Gen2. Nothing else in the pipeline cares which.

Local mode: LAKE_LOCAL_ROOT=<folder> (default data/lake), used by local_run.py.
Azure mode: LAKE_ACCOUNT_NAME=<storage account>, set by Terraform on the Function App.
Azure auth is Entra ID only (DefaultAzureCredential: az login locally, managed identity
in Azure). No keys, SAS or connection strings.
"""
import os
import pathlib
import tempfile
import time

_state = {"credential": None, "service": None, "token": None, "expires": 0.0}


def is_azure() -> bool:
    return bool(os.environ.get("LAKE_ACCOUNT_NAME"))


def _account() -> str:
    return os.environ["LAKE_ACCOUNT_NAME"]


def _local_root() -> pathlib.Path:
    return pathlib.Path(os.environ.get("LAKE_LOCAL_ROOT", "data/lake")).resolve()


def _credential():
    if _state["credential"] is None:
        from azure.identity import DefaultAzureCredential
        _state["credential"] = DefaultAzureCredential(exclude_interactive_browser_credential=True)
    return _state["credential"]


def table_uri(container: str, path: str) -> str:
    """URI of a Delta table, e.g. table_uri('silver', 'orders')."""
    if is_azure():
        return f"abfss://{container}@{_account()}.dfs.core.windows.net/{path}"
    return (_local_root() / container / path).as_posix()


def storage_options() -> dict | None:
    """delta-rs options: an Entra token (refreshed 5 minutes before expiry) in Azure, nothing locally."""
    if not is_azure():
        return None
    if _state["expires"] - time.time() < 300:
        token = _credential().get_token("https://storage.azure.com/.default")
        _state["token"], _state["expires"] = token.token, float(token.expires_on)
    return {"bearer_token": _state["token"]}


def _blob(container: str, path: str):
    if _state["service"] is None:
        from azure.storage.blob import BlobServiceClient
        _state["service"] = BlobServiceClient(f"https://{_account()}.blob.core.windows.net", credential=_credential())
    return _state["service"].get_blob_client(container, path)


def read_bytes(container: str, path: str, length: int | None = None) -> bytes:
    """Whole file, or only its first `length` bytes. Missing file -> FileNotFoundError (both modes)."""
    if is_azure():
        from azure.core.exceptions import HttpResponseError, ResourceNotFoundError
        blob = _blob(container, path)
        try:
            if not length:
                return blob.download_blob().readall()
            size = blob.get_blob_properties().size
            return blob.download_blob(offset=0, length=min(length, size)).readall() if size else b""
        except ResourceNotFoundError:
            raise FileNotFoundError(f"{container}/{path}") from None
        except HttpResponseError as exc:
            if exc.status_code == 404:
                raise FileNotFoundError(f"{container}/{path}") from None
            raise
    with open(_local_root() / container / path, "rb") as f:
        return f.read(length) if length else f.read()


def local_file(container: str, path: str) -> str:
    """A path DuckDB can read: the file itself locally, a temp download in Azure."""
    if not is_azure():
        return str(_local_root() / container / path)
    from azure.core.exceptions import ResourceNotFoundError
    target = pathlib.Path(tempfile.gettempdir()) / "chronos" / container / path
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        with open(target, "wb") as f:
            _blob(container, path).download_blob().readinto(f)
    except ResourceNotFoundError:
        raise FileNotFoundError(f"{container}/{path}") from None
    return str(target)


def write_bytes(container: str, path: str, data: bytes) -> None:
    if is_azure():
        _blob(container, path).upload_blob(data, overwrite=True)
        return
    target = _local_root() / container / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(data)
