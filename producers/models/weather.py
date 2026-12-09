"""Methods pertaining to weather data."""

import json
import logging
import random
from enum import IntEnum
from typing import Any

import requests

from config import REST_PROXY_URL, WEATHER_TOPIC
from models.producer import Producer
from models.schema_loader import load_json_schema

logger: logging.Logger = logging.getLogger(__name__)


class Weather(Producer):
    """Simulated weather, published through the Kafka REST Proxy."""

    Status = IntEnum(
        "Status", "sunny partly_cloudy cloudy windy precipitation", start=0
    )

    # The REST Proxy takes the schemas as JSON strings, so they are kept as dicts
    rest_key_schema: dict[str, Any] = load_json_schema("weather_key.json")
    rest_value_schema: dict[str, Any] = load_json_schema("weather_value.json")

    winter_months: frozenset[int] = frozenset({0, 1, 2, 3, 10, 11})
    summer_months: frozenset[int] = frozenset({6, 7, 8})

    def __init__(self, month: int) -> None:
        """Create the weather model.

        Args:
            month: Zero-based month used to pick the starting temperature.
        """
        # The AvroProducer is not used here: messages go through the REST Proxy
        super().__init__(WEATHER_TOPIC, key_schema=None, value_schema=None)

        self.status: IntEnum = Weather.Status.sunny
        self.temp: float = self._initial_temperature(month)

    @classmethod
    def _initial_temperature(cls, month: int) -> float:
        """Return the starting temperature (Fahrenheit) for a month."""
        if month in cls.winter_months:
            return 40.0
        if month in cls.summer_months:
            return 85.0
        return 70.0

    def _set_weather(self, month: int) -> None:
        """Randomly update the temperature and the status for a month."""
        mode: float = 0.0
        if month in Weather.winter_months:
            mode = -1.0
        elif month in Weather.summer_months:
            mode = 1.0
        self.temp += min(max(-20.0, random.triangular(-10.0, 10.0, mode)), 100.0)
        self.status = random.choice(list(Weather.Status))

    def run(self, month: int) -> None:
        """Update the weather and post it to the REST Proxy.

        Args:
            month: Zero-based month of the simulated time.

        Raises:
            requests.HTTPError: If the REST Proxy answers with an error.
        """
        self._set_weather(month)

        response: requests.Response = requests.post(
            f"{REST_PROXY_URL}/topics/{self.topic_name}",
            headers={"Content-Type": "application/vnd.kafka.avro.v2+json"},
            data=json.dumps(self._build_payload()),
        )
        response.raise_for_status()

        logger.debug(
            "sent weather data to kafka, temp: %s, status: %s",
            self.temp,
            self.status.name,
        )

    def _build_payload(self) -> dict[str, Any]:
        """Build the REST Proxy request body for the current weather."""
        return {
            "key_schema": json.dumps(Weather.rest_key_schema),
            "value_schema": json.dumps(Weather.rest_value_schema),
            "records": [
                {
                    "key": {"timestamp": self.time_millis()},
                    "value": {
                        "temperature": self.temp,
                        "status": self.status.name,
                    },
                }
            ],
        }
