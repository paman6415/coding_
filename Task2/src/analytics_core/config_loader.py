from __future__ import annotations
from typing import Any, Dict
import json

def load_configuration(path: str) -> Dict[str, Any]:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)
