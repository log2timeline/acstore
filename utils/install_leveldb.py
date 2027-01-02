#!/usr/bin/env python3
"""Installs optional leveldb test dependency on Linux when missing."""

import importlib.util
import subprocess
import sys

_LEVELDB_REQUIREMENT = (
    "leveldb @ git+https://github.com/joachimmetz/py-leveldb.git@0.202"
)

if __name__ == "__main__":
    if sys.platform == "linux" and importlib.util.find_spec("leveldb") is None:
        subprocess.check_call(
            [sys.executable, "-m", "pip", "install", _LEVELDB_REQUIREMENT]
        )
