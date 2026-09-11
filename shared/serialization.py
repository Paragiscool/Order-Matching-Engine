"""
JSON (de)serialization helpers for events on the Kafka wire.

Why this exists instead of just calling json.dumps/json.loads directly:
money fields are Decimal, and the default json module round-trips numbers
through float, which can silently lose precision. Using
`model_dump_json()` on the way out and `parse_float=Decimal` on the way in
keeps every service reading and writing the exact same numeric value.
"""

import json
from decimal import Decimal
from typing import Type, TypeVar

from pydantic import BaseModel

T = TypeVar("T", bound=BaseModel)


def dumps_event(event: BaseModel) -> bytes:
    return event.model_dump_json().encode("utf-8")


def loads_event(data: bytes, model: Type[T]) -> T:
    raw = json.loads(data.decode("utf-8"), parse_float=Decimal)
    return model.model_validate(raw)
