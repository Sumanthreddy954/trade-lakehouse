"""Streamlit loads changed files again only if they are in the dashboard folder. When a new version
arrives online, the server keeps running with the old lakehouse package in memory."""

import importlib
import sys
from pathlib import Path


def use() -> None:
    """If a file of the package is newer than what is in memory, forget what is in memory."""
    package = importlib.import_module("lakehouse")
    newest = max(path.stat().st_mtime for path in Path(package.__file__).parent.rglob("*.py"))
    if getattr(package, "newest_file", None) == newest:
        return
    for name in list(sys.modules):
        if name == "ui" or name.partition(".")[0] == "lakehouse":
            del sys.modules[name]
    importlib.import_module("lakehouse").newest_file = newest
