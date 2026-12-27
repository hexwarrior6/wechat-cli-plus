"""Publish local state only after the entire JSON document is written."""

import json
import os
import tempfile
from pathlib import Path


def write_state(path, data):
    target = Path(path)
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temp = tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=target.parent,
                                       delete=False)
    try:
        with temp:
            json.dump(data, temp)
        os.replace(temp.name, target)
    finally:
        Path(temp.name).unlink(missing_ok=True)
