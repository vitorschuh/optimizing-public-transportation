"""Helpers to load the Avro schemas stored next to the models."""

import json
from typing import Any

from confluent_kafka import avro
from avro.schema import Schema

from config import SCHEMAS_DIR


def load_avro_schema(filename: str) -> Schema:
    """Load an Avro schema as an object ready for the ``AvroProducer``.

    Args:
        filename: File name inside the schemas directory, e.g. ``"arrival_key.json"``.

    Returns:
        The parsed Avro schema.
    """
    return avro.load(str(SCHEMAS_DIR / filename))


def load_json_schema(filename: str) -> dict[str, Any]:
    """Load an Avro schema as a plain dict.

    The REST Proxy expects the schema serialized as a JSON string, so it
    does not need the parsed ``Schema`` object.

    Args:
        filename: File name inside the schemas directory.

    Returns:
        The schema as a dictionary.
    """
    with open(SCHEMAS_DIR / filename) as schema_file:
        schema: dict[str, Any] = json.load(schema_file)
    return schema
