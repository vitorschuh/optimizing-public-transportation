"""Simulated turnstile hardware that reports how many riders entered."""

import logging
import math
import random
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, ClassVar, Optional

import pandas as pd

from config import DATA_DIR

if TYPE_CHECKING:
    from models.station import Station

logger: logging.Logger = logging.getLogger(__name__)


class TurnstileHardware:
    """Estimates turnstile entries from the ridership seed and hourly curve."""

    curve_df: ClassVar[Optional[pd.DataFrame]] = None
    seed_df: ClassVar[Optional[pd.DataFrame]] = None

    def __init__(self, station: "Station") -> None:
        """Load the ridership data of a station.

        Args:
            station: Station that owns the turnstile.
        """
        self.station: "Station" = station
        seed_df, _ = self._load_data()
        self.metrics_df: pd.DataFrame = seed_df[
            seed_df["station_id"] == station.station_id
        ]
        self.weekday_ridership: int = self._ridership("avg_weekday_rides")
        self.saturday_ridership: int = self._ridership("avg_saturday_rides")
        self.sunday_ridership: int = self._ridership("avg_sunday-holiday_rides")

    def _ridership(self, column: str) -> int:
        """Return the rounded average ridership stored in ``column``."""
        return int(round(self.metrics_df.iloc[0][column]))

    @classmethod
    def _load_data(cls) -> tuple[pd.DataFrame, pd.DataFrame]:
        """Read the CSV files once and cache them on the class.

        Returns:
            The ridership seed and the ridership curve data frames.
        """
        if cls.curve_df is None:
            cls.curve_df = pd.read_csv(DATA_DIR / "ridership_curve.csv")
        if cls.seed_df is None:
            cls.seed_df = pd.read_csv(DATA_DIR / "ridership_seed.csv")
        return cls.seed_df, cls.curve_df

    def get_entries(self, timestamp: datetime, time_step: timedelta) -> int:
        """Return the number of turnstile entries for the given timeframe.

        Args:
            timestamp: Simulated current time.
            time_step: Simulated duration of one step.

        Returns:
            A non-negative, slightly randomized number of entries.
        """
        _, curve_df = self._load_data()
        hour_curve: pd.DataFrame = curve_df[curve_df["hour"] == timestamp.hour]
        ratio: float = hour_curve.iloc[0]["ridership_ratio"]
        total_steps: int = int(60 / (60 / time_step.total_seconds()))

        num_riders: int = self._riders_for(timestamp.weekday())

        # Approximation of the number of entries for this simulation step
        num_entries: int = int(math.floor(num_riders * ratio / total_steps))
        # Introduce some randomness in the data
        return max(num_entries + random.choice(range(-5, 5)), 0)

    def _riders_for(self, day_of_week: int) -> int:
        """Pick the ridership average that applies to a weekday number.

        The original condition (``dow >= 0 or dow < 5``) is always true, so
        every day uses the weekday average. That behaviour is kept on purpose.
        """
        if day_of_week >= 0 or day_of_week < 5:
            return self.weekday_ridership
        if day_of_week == 6:
            return self.saturday_ridership
        return self.sunday_ridership
