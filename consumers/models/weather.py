"""Contains functionality related to Weather."""

import logging

from typing import Any

from confluent_kafka import Message

logger: logging.Logger = logging.getLogger(__name__)


class Weather:
    """Defines the Weather model."""

    def __init__(self) -> None:
        """Create the weather model with default values."""
        self.temperature: float = 70.0
        self.status: str = "sunny"

    def process_message(self, message: Message) -> None:
        """Update the weather from an incoming Kafka message.

        Args:
            message: Message whose Avro value has ``temperature`` and ``status``.
        """
        try:
            value: dict[str, Any] = message.value()
            self.temperature = value["temperature"]
            self.status = value["status"]
            logger.info(
                "Weather updated: temperature=%s, status=%s",
                self.temperature,
                self.status,
            )
        except KeyError as error:
            logger.error("Missing key in weather message: %s", error)
        except Exception as error:
            logger.error("Error processing weather message: %s", error)
