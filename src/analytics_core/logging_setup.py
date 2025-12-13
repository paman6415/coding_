from __future__ import annotations
import logging
import sys
import json

class StructuredLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        data = {
            "level": record.levelname,
            "message": record.getMessage(),
            "logger": record.name,
        }
        return json.dumps(data)

def initialize_logging(level: int = logging.WARNING) -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(StructuredLogFormatter())
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level)
