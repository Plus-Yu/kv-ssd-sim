"""Decode one line of the object journal; standalone archive audits can use stdlib Python."""

try:
    from orjson import loads as decode_event
except ModuleNotFoundError as error:
    if error.name != "orjson":
        raise
    from json import loads as decode_event

__all__ = ["decode_event"]
