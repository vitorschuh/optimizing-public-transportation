"""Creates a turnstile data producer."""

import logging
import time
from datetime import datetime, timedelta
from typing import TYPE_CHECKING

from config import TURNSTILE_TOPIC
from models.producer import Producer
from models.schema_loader import load_avro_schema
from models.turnstile_hardware import TurnstileHardware

if TYPE_CHECKING:
    from models.station import Station

logger: logging.Logger = logging.getLogger(__name__)


class Turnstile(Producer):
    """Produces one message per rider entering a station.

    All stations share a single topic because KSQL builds its table from one
    topic. The key is a unique string: KSQL 5.5 reads keys as strings and
    collapses binary (Avro ``long``) keys.
    """

    key_schema = load_avro_schema("turnstile_key.json")
    value_schema = load_avro_schema("turnstile_value.json")

    def __init__(self, station: "Station") -> None:
        """Create the turnstile.

        Args:
            station: Station that owns the turnstile.
        """
        super().__init__(
            TURNSTILE_TOPIC,
            key_schema=Turnstile.key_schema,
            value_schema=Turnstile.value_schema,
        )
        self.station: "Station" = station
        self.turnstile_hardware: TurnstileHardware = TurnstileHardware(station)

    def run(self, timestamp: datetime, time_step: timedelta) -> None:
        """Simulate riders entering through the turnstile.

        Args:
            timestamp: Simulated current time.
            time_step: Simulated duration of one step.
        """
        num_entries: int = self.turnstile_hardware.get_entries(timestamp, time_step)

        for _ in range(num_entries):
            self.producer.produce(
                topic=self.topic_name,
                key={"timestamp": str(time.time_ns())},
                value={
                    "station_id": self.station.station_id,
                    "station_name": self.station.name,
                    "line": self.station.color.name,
                },
            )
            self.producer.poll(0)
