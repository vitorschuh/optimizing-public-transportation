"""Contains functionality related to Lines."""

import json
import logging
from typing import Any, Optional

from confluent_kafka import Message

from config import STATION_TOPIC_MARKER, STATIONS_TABLE_TOPIC, TURNSTILE_SUMMARY_TOPIC
from models.line import Line

logger: logging.Logger = logging.getLogger(__name__)


class Lines:
    """Contains all train lines and dispatches messages to the right one."""

    def __init__(self) -> None:
        """Create the three lines."""
        self.red_line: Line = Line("red")
        self.green_line: Line = Line("green")
        self.blue_line: Line = Line("blue")
        self._by_color: dict[str, Line] = {
            "red": self.red_line,
            "green": self.green_line,
            "blue": self.blue_line,
        }

    def process_message(self, message: Message) -> None:
        """Dispatch a message to the line it belongs to.

        Args:
            message: Station, arrival or turnstile summary message.
        """
        topic: str = message.topic()
        if STATION_TOPIC_MARKER in topic:
            self._dispatch_station_message(message)
        elif topic == TURNSTILE_SUMMARY_TOPIC:
            # The summary has no line, so every line looks for the station
            for line in self._by_color.values():
                line.process_message(message)
        else:
            logger.info("ignoring non-lines message %s", topic)

    def _dispatch_station_message(self, message: Message) -> None:
        """Send a station or arrival message to the line named in its value."""
        value: dict[str, Any]
        if message.topic() == STATIONS_TABLE_TOPIC:
            value = json.loads(message.value())
        else:
            value = message.value()
        line: Optional[Line] = self._by_color.get(value["line"])
        if line is None:
            logger.debug("discarding unknown line msg %s", value["line"])
            return
        line.process_message(message)
