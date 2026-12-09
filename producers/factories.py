"""Factories that assemble the objects used by the simulation."""

import datetime

import pandas as pd

from models import Line

WEEKDAYS: list[str] = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"]
TEN_MINUTE_FREQUENCY: datetime.timedelta = datetime.timedelta(minutes=10)


def create_lines(stations_df: pd.DataFrame) -> list[Line]:
    """Create one ``Line`` per color from the stations data.

    Args:
        stations_df: Content of ``cta_stations.csv`` sorted by ``order``. It
            has one boolean column per line color.

    Returns:
        The blue, red and green lines, in that order.
    """
    return [
        Line(Line.colors.blue, stations_df[stations_df["blue"]]),
        Line(Line.colors.red, stations_df[stations_df["red"]]),
        Line(Line.colors.green, stations_df[stations_df["green"]]),
    ]


def create_default_schedule() -> dict[int, dict[int, datetime.timedelta]]:
    """Create the default schedule: one train every ten minutes, every day.

    Returns:
        Mapping of weekday number (0 = Monday) to ``{hour: frequency}``.
    """
    return {day: {0: TEN_MINUTE_FREQUENCY} for day in range(len(WEEKDAYS))}
