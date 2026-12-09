"""Defines a time simulation responsible for executing any registered producers."""

import datetime
import logging
import logging.config
import time
from pathlib import Path
from typing import Optional

import pandas as pd

# Import logging before models to ensure configuration is picked up
logging.config.fileConfig(f"{Path(__file__).parent}/logging.ini")

from config import DATA_DIR  # noqa: E402
from connector import configure_connector  # noqa: E402
from factories import create_default_schedule, create_lines  # noqa: E402
from models import Line, Weather  # noqa: E402

logger: logging.Logger = logging.getLogger(__name__)


class TimeSimulation:
    """Advances a simulated clock and runs every line and the weather."""

    def __init__(
        self,
        sleep_seconds: int = 5,
        time_step: Optional[datetime.timedelta] = None,
        schedule: Optional[dict[int, dict[int, datetime.timedelta]]] = None,
    ) -> None:
        """Initialize the simulation.

        Args:
            sleep_seconds: Real seconds to wait between simulation steps.
            time_step: Simulated time that passes per step; defaults to
                ``sleep_seconds`` minutes.
            schedule: Train schedule; defaults to a train every ten minutes.
        """
        self.sleep_seconds: int = sleep_seconds
        self.time_step: datetime.timedelta = time_step or datetime.timedelta(
            minutes=sleep_seconds
        )
        self.schedule: dict[int, dict[int, datetime.timedelta]] = (
            schedule or create_default_schedule()
        )

        raw_df: pd.DataFrame = pd.read_csv(DATA_DIR / "cta_stations.csv").sort_values(
            "order"
        )
        self.train_lines: list[Line] = create_lines(raw_df)

    def run(self) -> None:
        """Run the simulation until interrupted with Ctrl+C."""
        curr_time: datetime.datetime = datetime.datetime.now(
            datetime.timezone.utc
        ).replace(hour=0, minute=0, second=0, microsecond=0)
        logger.info("Beginning simulation, press Ctrl+C to exit at any time")
        logger.info("loading kafka connect jdbc source connector")
        configure_connector()

        logger.info("beginning cta train simulation")
        weather: Weather = Weather(curr_time.month)
        try:
            while True:
                logger.debug("simulation running: %s", curr_time.isoformat())
                # Send weather on the top of the hour
                if curr_time.minute == 0:
                    weather.run(curr_time.month)
                for line in self.train_lines:
                    line.run(curr_time, self.time_step)
                curr_time += self.time_step
                time.sleep(self.sleep_seconds)
        except KeyboardInterrupt:
            logger.info("Shutting down")
            for line in self.train_lines:
                line.close()


if __name__ == "__main__":
    TimeSimulation().run()
