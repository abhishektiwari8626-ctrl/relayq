"""Reads .sql files in which every statement starts with a `-- name: ...` line."""

import re
from importlib import resources


def load_queries(package: str) -> dict[str, str]:
    """The statements of the package's queries.sql, by name."""
    text = (resources.files(package) / "queries.sql").read_text(encoding="utf-8")
    # Splits into ["", name, sql, name, sql, ...].
    parts = re.split(r"^-- name: (\w+)\n", text, flags=re.MULTILINE)
    return dict(zip(parts[1::2], parts[2::2], strict=True))
