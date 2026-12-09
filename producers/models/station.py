"""A CTA "L" station that produces train arrival events."""

import logging
from enum import IntEnum
from typing import Optional

from models.naming import arrivals_topic_for
from models.producer import Producer
from models.schema_loader import load_avro_schema
from models.train import Train
from models.turnstile import Turnstile

logger: logging.Logger = logging.getLogger(__name__)


class Station(Producer):
    """Defines a single station."""

    key_schema = load_avro_schema("arrival_key.json")
    value_schema = load_avro_schema("arrival_value.json")

    def __init__(
        self,
        station_id: int,
        name: str,
        color: IntEnum,
        direction_a: Optional["Station"] = None,
        direction_b: Optional["Station"] = None,
    ) -> None:
        """Create a station and its turnstile.

        Args:
            station_id: Unique station identifier.
            name: Human readable station name.
            color: Line the station belongs to.
            direction_a: Neighbour station in direction ``a``.
            direction_b: Neighbour station in direction ``b``.
        """
        self.name: str = name
        super().__init__(
            arrivals_topic_for(name),
            key_schema=Station.key_schema,
            value_schema=Station.value_schema,
        )

        self.station_id: int = int(station_id)
        self.color: IntEnum = color
        self.dir_a: Optional[Station] = direction_a
        self.dir_b: Optional[Station] = direction_b
        self.a_train: Optional[Train] = None
        self.b_train: Optional[Train] = None
        self.turnstile: Turnstile = Turnstile(self)

    def run(
        self,
        train: Train,
        direction: str,
        prev_station_id: Optional[int],
        prev_direction: Optional[str],
    ) -> None:
        """Produce a train arrival event.

        Args:
            train: Train that arrived.
            direction: ``"a"`` or ``"b"``.
            prev_station_id: Station the train came from, if any.
            prev_direction: Direction the train was travelling, if any.
        """
        self.producer.produce(
            topic=self.topic_name,
            key={"timestamp": self.time_millis()},
            value={
                "station_id": self.station_id,
                "train_id": train.train_id,
                "direction": direction,
                "line": self.color.name,
                "train_status": train.status.name,
                "prev_station_id": prev_station_id,
                "prev_direction": prev_direction,
            },
        )

    def __str__(self) -> str:
        return "Station | {:^5} | {:<30} | Direction A: | {:^5} | departing to {:<30} | Direction B: | {:^5} | departing to {:<30} | ".format(
            self.station_id,
            self.name,
            self.a_train.train_id if self.a_train is not None else "---",
            self.dir_a.name if self.dir_a is not None else "---",
            self.b_train.train_id if self.b_train is not None else "---",
            self.dir_b.name if self.dir_b is not None else "---",
        )

    def __repr__(self) -> str:
        return str(self)

    def arrive_a(
        self,
        train: Train,
        prev_station_id: Optional[int],
        prev_direction: Optional[str],
    ) -> None:
        """Denote a train arrival at this station in the ``a`` direction."""
        self.a_train = train
        self.run(train, "a", prev_station_id, prev_direction)

    def arrive_b(
        self,
        train: Train,
        prev_station_id: Optional[int],
        prev_direction: Optional[str],
    ) -> None:
        """Denote a train arrival at this station in the ``b`` direction."""
        self.b_train = train
        self.run(train, "b", prev_station_id, prev_direction)

    def close(self) -> None:
        """Close the turnstile and this station's producer."""
        self.turnstile.close()
        super().close()
