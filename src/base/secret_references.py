"""
Secret references of the Arpe.io command lines (FastTransfer 1.2+, FastBCP 1.8.1+).

``{secret:<store>:<path>}`` or ``{secret:<path>}`` (default store: wincred on
Windows, file on Linux), as the whole value of a password option, as the whole
value of any key of a connection string, or as the password of the user in a
``uri=``. The product reads the secret itself, before it connects. The
``keyring`` and ``bao`` stores, and ``#Field`` after a ``keepass`` or ``bao``
path, are FastTransfer 1.3+.
"""

import re
from typing import Optional

SECRET_PREFIX = "{secret:"
SECRET_STORES = ("env", "wincred", "keyring", "keepass", "file", "bao")
_SECRET_IN_TEXT = re.compile(r"\{secret:[^{}]*\}")


def is_secret_reference(value: Optional[str]) -> bool:
    """Whether a password option holds a secret reference (the products read a
    value starting with ``{secret:`` as one)."""
    return isinstance(value, str) and value.startswith(SECRET_PREFIX)


def secret_references(text: Optional[str]) -> list:
    """The secret references written in a connection string (or any value)."""
    if not isinstance(text, str):
        return []
    return _SECRET_IN_TEXT.findall(text)


def secret_store(reference: str) -> Optional[str]:
    """The store a reference names (``env``, ``wincred``, ``keyring``, ``keepass``,
    ``file``, ``bao``), or None when it uses the default store."""
    body = reference[len(SECRET_PREFIX):].rstrip("}")
    store, sep, _ = body.partition(":")
    return store.lower() if sep and store.lower() in SECRET_STORES else None
