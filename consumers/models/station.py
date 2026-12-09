"""Contains functionality related to Stations."""

import logging
from typing import Any, Optional

logger: logging.Logger = logging.getLogger(__name__)

TrainInfo = dict[str, Any]


class Station:
    """Defines the Station Model."""

    def __init__(self, station_id: int, station_name: str, order: int) -> None:
        """Create a station model.

        Args:
            station_id: Unique station identifier.
            station_name: Human readable name.
            order: Position of the station on its line.
        """
        self.station_id: int = station_id
        self.station_name: str = station_name
        self.order: int = order
        self.dir_a: Optional[TrainInfo] = None
        self.dir_b: Optional[TrainInfo] = None
        self.num_turnstile_entries: int = 0

    @classmethod
    def from_message(cls, value: dict[str, Any]) -> "Station":
        """Create a station from a Faust ``TransformedStation`` message.

        Args:
            value: Decoded message value.

        Returns:
            The station described by the message.
        """
        return cls(value["station_id"], value["station_name"], value["order"])

    def handle_departure(self, direction: str) -> None:
        """Remove the train that departed in the given direction."""
        if direction == "a":
            self.dir_a = None
        else:
            self.dir_b = None

    def handle_arrival(self, direction: str, train_id: str, train_status: str) -> None:
        """Record a train arrival.

        Args:
            direction: ``"a"`` or ``"b"``.
            train_id: Identifier of the arriving train.
            train_status: Status such as ``"in_service"``.
        """
        status_dict: TrainInfo = {
            "train_id": train_id,
            "status": train_status.replace("_", " "),
        }
        if direction == "a":
            self.dir_a = status_dict
        else:
            self.dir_b = status_dict

    def process_message(self, json_data: dict[str, Any]) -> None:
        """Update the turnstile count from a ``TURNSTILE_SUMMARY`` message."""
        self.num_turnstile_entries = json_data["COUNT"]
