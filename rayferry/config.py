"""Stores named once and used by name, as rclone's remotes are. The config file is
$RAYFERRY_CONFIG, or config.toml in $XDG_CONFIG_HOME/rayferry (~/.config/rayferry):

    [stores.lake]
    uri = "s3://data-lake/events"
    region = "us-west-2"
    profile = "prod"

Then `rayferry copy lake:2025/01 /mnt/x` copies s3://data-lake/events/2025/01 with the store's
other keys as its options; a --src-opt or --dst-opt given too wins over them.
"""

from __future__ import annotations

import os
import tomllib
from pathlib import Path

ENV = "RAYFERRY_CONFIG"


def path() -> Path:
    if given := os.environ.get(ENV):
        return Path(given)
    return Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config") / "rayferry" / (
        "config.toml")


def stores() -> dict[str, dict[str, str]]:
    """The named stores, each its uri and options; none without a config file."""
    where = path()
    if not where.is_file():
        return {}
    with open(where, "rb") as f:
        try:
            table = tomllib.load(f)
        except tomllib.TOMLDecodeError as exc:
            raise ValueError(f"{where}: {exc}") from None
    out: dict[str, dict[str, str]] = {}
    for name, store in table.get("stores", {}).items():
        if not isinstance(store, dict) or not isinstance(store.get("uri"), str):
            raise ValueError(f"{where}: [stores.{name}] needs a uri")
        out[name] = {k: str(v).lower() if isinstance(v, bool) else str(v)
                     for k, v in store.items()}
    return out


def resolve(where: str, named: dict[str, dict[str, str]]) -> tuple[str, dict[str, str]]:
    """NAME:PATH as its store's uri joined with PATH, and the store's options. Anything else,
    such as s3://bucket or a local path, as it is, with none."""
    name, colon, rest = where.partition(":")
    if not colon or name not in named or rest.startswith("//"):
        return where, {}
    options = dict(named[name])
    uri = options.pop("uri").rstrip("/")
    return (f"{uri}/{rest.lstrip('/')}" if rest else uri), options
