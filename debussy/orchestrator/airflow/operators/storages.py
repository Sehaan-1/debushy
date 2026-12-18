"""The storages Debussy's own Airflow operators read and write.

They are collected from the Airflow side of each provider.

Each ``debussy.provider.<kind>.<name>.airflow`` module (``CLOUD_STORAGE_MODULES``)
declares its storages in a ``STORAGES`` dict: storage type -> its URI
schemes, the provider package, and the operations it supports, built on the
provider's hooks:

* ``download(uri, local_path, conn_id)`` and ``upload(local_path, uri,
  conn_id)``, for ``StorageToStorageOperator``;
* ``read(uri, conn_id) -> bytes`` and ``replace_directory(uri, file_name,
  data, conn_id) -> uri``, for the database operators;
* ``list(pattern, conn_id) -> uris``, the files matching ``*`` in a file
  name, for the reverse ETL's load of sharded exports;
* ``delete_directory(uri, conn_id)``, for the staged credentials.

The hook of a URI is picked by its scheme (``gs://`` -> Cloud Storage). A
path without a scheme is ``local``. When a provider is missing, ``read``,
``list``, ``download`` and ``replace_directory`` use Debussy's own storage functions
(``debussy.provider.routing.storage``, with the client libraries and the Airflow
connection's credentials), as the actions' fallback does.
"""

import logging
import os
import shutil
from importlib import import_module
from urllib.parse import urlsplit

from debussy.provider import airflow_modules

log = logging.getLogger(__name__)

#: The modules with each provider's Airflow side, which declare its storages
#: (``debussy.provider``).
CLOUD_STORAGE_MODULES = airflow_modules()


def _path(uri: str) -> str:
    return uri[len("file://") :] if uri.startswith("file://") else uri


def _local_download(path, local_path, conn_id):
    shutil.copyfile(_path(path), local_path)


def _local_upload(local_path, path, conn_id):
    path = _path(path)
    directory = os.path.dirname(path)
    if directory:
        os.makedirs(directory, exist_ok=True)
    shutil.copyfile(local_path, path)


def _local_read(path, conn_id):
    with open(_path(path), "rb") as file:
        return file.read()


def _local_list(pattern, conn_id):
    from debussy.provider.routing.storage import list_files

    return list_files(_path(pattern))


def _local_replace_directory(path, file_name, data, conn_id):
    from debussy.provider.routing.storage import replace_directory

    return replace_directory(path, file_name, data)


def _local_delete_directory(path, conn_id):
    from debussy.provider.routing.storage import delete_directory

    delete_directory(path)


LOCAL = {
    "schemes": ("file",),
    "delete_directory": _local_delete_directory,
    "download": _local_download,
    "upload": _local_upload,
    "read": _local_read,
    "list": _local_list,
    "replace_directory": _local_replace_directory,
    "provider": None,
}


def storages() -> dict[str, dict]:
    """Storage type -> its operations, from every provider module."""
    found = {"local": LOCAL}
    for module_name in CLOUD_STORAGE_MODULES:
        found.update(getattr(import_module(module_name), "STORAGES", {}))
    return found


def storage_type(uri: str) -> str:
    """The storage type of ``uri``, by its scheme. A path is ``local``."""
    scheme = urlsplit(uri.strip()).scheme
    if not scheme:
        return "local"
    for name, storage in storages().items():
        if scheme in storage["schemes"]:
            return name
    raise ValueError(f"Unsupported storage {uri!r}")


def operation(storage: str, name: str):
    """The ``name`` operation of the storage type ``storage``."""
    found = storages()
    if storage not in found:
        raise ValueError(
            f"Unsupported storage type {storage!r}: use {', '.join(sorted(found))}"
        )
    try:
        return found[storage][name]
    except KeyError:
        raise ValueError(f"{storage} storage does not support {name}") from None


def _with_fallback(uri: str, name: str, fallback, log_):
    """The ``name`` operation for ``uri``, or ``fallback`` if its provider is missing.

    ``fallback`` is Debussy's own storage function.
    """
    storage = storage_type(uri)
    function = operation(storage, name)

    def run(*args):
        try:
            return function(*args)
        except ModuleNotFoundError as error:
            if not (error.name or "").startswith("airflow.providers"):
                raise
            package = storages()[storage]["provider"]
            log_.warning(
                "%s is not installed: using Debussy's own %s storage functions "
                "(debussy.provider.routing.storage) instead.",
                package,
                storage,
            )
            return fallback(*args)

    return run


def read(uri: str, conn_id: str | None = None, log_=log) -> bytes:
    """The bytes of the file at ``uri``, with its provider's hook."""
    from debussy.provider.routing.storage import read_file

    return _with_fallback(uri, "read", read_file, log_)(uri, conn_id)


def list_files(pattern: str, conn_id: str | None = None, log_=log) -> list[str]:
    """The files matching ``pattern`` (``*`` in the file name), sorted.

    It lists them with its provider's hook.
    """
    from debussy.provider.routing import storage

    return _with_fallback(pattern, "list", storage.list_files, log_)(pattern, conn_id)


def download(uri: str, local_path: str, conn_id: str | None = None, log_=log) -> None:
    """Copy the file at ``uri`` to ``local_path``, with its provider's hook."""
    from debussy.provider.routing import storage

    run = _with_fallback(uri, "download", storage.download_file, log_)
    run(uri, local_path, conn_id)


def replace_directory(
    uri: str, file_name: str, data: bytes, conn_id: str | None = None, log_=log
) -> str:
    """Replace the files under ``uri`` with one file.

    It uses its provider's hook. Returns the file's URI.
    """
    from debussy.provider.routing import storage

    uri = uri.strip().rstrip("/")
    run = _with_fallback(uri, "replace_directory", storage.replace_directory, log_)
    return run(uri, file_name, data, conn_id)


def delete_directory(uri: str, conn_id: str | None = None, log_=log) -> None:
    """Delete the files under ``uri``, with its provider's hook."""
    from debussy.provider.routing import storage

    uri = uri.strip().rstrip("/")
    run = _with_fallback(uri, "delete_directory", storage.delete_directory, log_)
    run(uri, conn_id)
