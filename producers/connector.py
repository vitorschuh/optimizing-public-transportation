"""Configures a Kafka Connect connector for the Postgres station data."""

import json
import logging
import os
from typing import Any

import requests
from dotenv import load_dotenv

from config import CONNECT_TOPIC_PREFIX, KAFKA_CONNECT_URL

load_dotenv()  # take environment variables from .env
logger: logging.Logger = logging.getLogger(__name__)

CONNECTOR_NAME: str = "stations"


def build_connector_config() -> dict[str, Any]:
    """Build the JDBC source connector definition.

    Credentials are read from the environment (see ``.env.example``).

    Returns:
        The body expected by the Kafka Connect ``POST /connectors`` endpoint.
    """
    json_converter: str = "org.apache.kafka.connect.json.JsonConverter"
    return {
        "name": CONNECTOR_NAME,
        "config": {
            "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
            "key.converter": json_converter,
            "key.converter.schemas.enable": "true",
            "value.converter": json_converter,
            "value.converter.schemas.enable": "true",
            "batch.max.rows": "500",
            "connection.url": "jdbc:postgresql://postgres:5432/cta",
            "connection.user": os.environ["POSTGRES_CONNECTION_USER"],
            "connection.password": os.environ["POSTGRES_CONNECTION_PASSWORD"],
            "table.whitelist": "stations",
            "mode": "incrementing",
            "incrementing.column.name": "stop_id",
            "topic.prefix": CONNECT_TOPIC_PREFIX,
            # The table never changes, so poll every 10 minutes
            "poll.interval.ms": "600000",
        },
    }


def connector_exists() -> bool:
    """Return whether the connector is already registered."""
    response: requests.Response = requests.get(f"{KAFKA_CONNECT_URL}/{CONNECTOR_NAME}")
    return response.status_code == 200


def configure_connector() -> None:
    """Create the connector unless it already exists.

    Raises:
        requests.HTTPError: If Kafka Connect rejects the configuration.
    """
    logger.debug("creating or updating kafka connect connector...")

    if connector_exists():
        logger.debug("connector already created skipping recreation")
        return

    response: requests.Response = requests.post(
        KAFKA_CONNECT_URL,
        headers={"Content-Type": "application/json"},
        data=json.dumps(build_connector_config()),
    )
    response.raise_for_status()
    logger.debug("connector created successfully")


if __name__ == "__main__":
    configure_connector()
