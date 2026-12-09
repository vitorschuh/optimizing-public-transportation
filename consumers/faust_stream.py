"""Defines trends calculations for stations."""

import logging
from typing import Optional

import faust

from config import CONNECT_STATIONS_TOPIC, FAUST_BROKER, STATIONS_TABLE_TOPIC

logger: logging.Logger = logging.getLogger(__name__)


class Station(faust.Record):
    """Station row as written by Kafka Connect."""

    stop_id: int
    direction_id: str
    stop_name: str
    station_name: str
    station_descriptive_name: str
    station_id: int
    order: int
    red: bool
    blue: bool
    green: bool


class StationEnvelope(faust.Record):
    """Kafka Connect JSON envelope: ``{"schema": ..., "payload": ...}``.

    The ``schema`` field is ignored; only the payload is decoded.
    """

    payload: Station


class TransformedStation(faust.Record):
    """Station reduced to the fields the web page needs."""

    station_id: int
    station_name: str
    order: int
    line: Optional[str]


def resolve_line_color(station: Station) -> Optional[str]:
    """Return the color of the line a station row belongs to.

    Args:
        station: Station row.

    Returns:
        ``"red"``, ``"blue"`` or ``"green"``, or ``None`` if the row has no line.
    """
    if station.red:
        return "red"
    if station.blue:
        return "blue"
    if station.green:
        return "green"
    return None


def transform_station(station: Station) -> TransformedStation:
    """Convert a Connect station row into the output record.

    Args:
        station: Station row.

    Returns:
        The transformed station.
    """
    return TransformedStation(
        station_id=station.station_id,
        station_name=station.station_name,
        order=station.order,
        line=resolve_line_color(station),
    )


app: faust.App = faust.App("stations-stream", broker=FAUST_BROKER, store="memory://")
topic: faust.TopicT = app.topic(CONNECT_STATIONS_TOPIC, value_type=StationEnvelope)
out_topic: faust.TopicT = app.topic(STATIONS_TABLE_TOPIC, partitions=1)

table: faust.Table = app.Table(
    STATIONS_TABLE_TOPIC,
    default=None,
    partitions=1,
    changelog_topic=out_topic,
)


@app.agent(topic)
async def station_event(stations: faust.StreamT) -> None:
    """Transform every station envelope and store it in the table."""
    async for envelope in stations:
        transformed_station: TransformedStation = transform_station(envelope.payload)
        table[transformed_station.station_id] = transformed_station
        logger.info("Transformed Station: %s", transformed_station)


if __name__ == "__main__":
    app.main()
