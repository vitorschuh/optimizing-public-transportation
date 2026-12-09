"""Configures KSQL to combine station and turnstile data."""

import json
import logging

import requests

import topic_check
from config import KSQL_URL, TURNSTILE_SUMMARY_TOPIC, TURNSTILE_TOPIC

logger: logging.Logger = logging.getLogger(__name__)

KSQL_STATEMENT: str = f"""
CREATE TABLE turnstile (
    station_id INT,
    station_name VARCHAR,
    line VARCHAR
) WITH (
    KAFKA_TOPIC='{TURNSTILE_TOPIC}',
    VALUE_FORMAT='AVRO'
);

CREATE TABLE turnstile_summary
WITH (VALUE_FORMAT = 'JSON') AS
    SELECT
        station_id,
        COUNT(station_id) AS count
    FROM turnstile
    GROUP BY station_id;
"""


def execute_statement() -> None:
    """Run the KSQL statements unless the summary topic already exists.

    Raises:
        requests.HTTPError: If the KSQL server answers with an error.
    """
    if topic_check.topic_exists(TURNSTILE_SUMMARY_TOPIC):
        return

    logger.debug("executing ksql statement...")

    response: requests.Response = requests.post(
        f"{KSQL_URL}/ksql",
        headers={"Content-Type": "application/vnd.ksql.v1+json"},
        data=json.dumps(
            {
                "ksql": KSQL_STATEMENT,
                "streamsProperties": {"ksql.streams.auto.offset.reset": "earliest"},
            }
        ),
    )
    response.raise_for_status()


if __name__ == "__main__":
    execute_statement()
