"""Contains functionality related to Lines."""

import json
import logging
from typing import Any, Callable, Optional

from confluent_kafka import Message

from config import (
    ARRIVALS_TOPIC_PREFIX,
    STATIONS_TABLE_TOPIC,
    TURNSTILE_SUMMARY_TOPIC,
)
from models.station import Station

logger: logging.Logger = logging.getLogger(__name__)

COLOR_CODES: dict[str, str] = {
    "blue": "#1E90FF",
    "red": "#DC143C",
    "green": "#32CD32",
}
DEFAULT_COLOR_CODE: str = "0xFFFFFF"


class Line:
    """Defines the Line Model."""

    def __init__(self, color: str) -> None:
        """Create a line.

        Args:
            color: ``"blue"``, ``"red"`` or ``"green"``.
        """
        self.color: str = color
        self.color_code: str = COLOR_CODES.get(color, DEFAULT_COLOR_CODE)
        self.stations: dict[int, Station] = {}

    def process_message(self, message: Message) -> None:
        """Route a Kafka message to the handler of its topic.

        Args:
            message: Message received from any of the consumed topics.
        """
        topic: str = message.topic()
        handler: Optional[Callable[[Message], None]] = self._select_handler(topic)
        if handler is None:
            logger.debug("unable to find handler for message from topic %s", topic)
            return
        handler(message)

    def _select_handler(self, topic: str) -> Optional[Callable[[Message], None]]:
        """Pick the handler for a topic, or ``None`` if there is none."""
        if topic == STATIONS_TABLE_TOPIC:
            return self._handle_station
        if topic.startswith(ARRIVALS_TOPIC_PREFIX):
            return self._handle_arrival
        if topic == TURNSTILE_SUMMARY_TOPIC:
            return self._handle_turnstile_summary
        return None

    def _handle_station(self, message: Message) -> None:
        """Add the station to this line's data model."""
        try:
            value: dict[str, Any] = json.loads(message.value())
            if value["line"] != self.color:
                return
            self.stations[value["station_id"]] = Station.from_message(value)
        except Exception as error:
            logger.fatal("bad station? %s, %s", message.value(), error)

    def _handle_arrival(self, message: Message) -> None:
        """Update train locations from an arrival message."""
        value: dict[str, Any] = message.value()
        prev_station_id: Any = value.get("prev_station_id")
        prev_dir: Optional[str] = value.get("prev_direction")
        if prev_dir is not None and prev_station_id is not None:
            prev_station: Optional[Station] = self.stations.get(prev_station_id)
            if prev_station is not None:
                prev_station.handle_departure(prev_dir)
            else:
                logger.debug("unable to handle previous station due to missing station")
        else:
            logger.debug(
                "unable to handle previous station due to missing previous info"
            )

        station_id: Any = value.get("station_id")
        station: Optional[Station] = self.stations.get(station_id)
        if station is None:
            logger.debug("unable to handle message due to missing station")
            return
        direction: Any = value.get("direction")
        train_id: Any = value.get("train_id")
        train_status: Any = value.get("train_status")
        station.handle_arrival(direction, train_id, train_status)

    def _handle_turnstile_summary(self, message: Message) -> None:
        """Update the turnstile count of a station."""
        json_data: dict[str, Any] = json.loads(message.value())
        station: Optional[Station] = self.stations.get(json_data["STATION_ID"])
        if station is None:
            logger.debug("unable to handle message due to missing station")
            return
        station.process_message(json_data)
