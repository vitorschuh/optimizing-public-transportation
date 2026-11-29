"""Defines trends calculations for stations"""

import logging
from typing import Dict

import faust

logger = logging.getLogger(__name__)

_FAUST_IO_TOPICS: Dict[str, str] = {
    "input": "org.chicago.cta.connect.stations",
    "output": "org.chicago.cta.stations.table.v1",
}


# Faust will ingest records from Kafka in this format
class Station(faust.Record):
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
    payload: Station


# Faust will produce records to Kafka in this format
class TransformedStation(faust.Record):
    station_id: int
    station_name: str
    order: int
    line: str


app = faust.App("stations-stream", broker="kafka://localhost:9092", store="memory://")
topic = app.topic(_FAUST_IO_TOPICS["input"], value_type=StationEnvelope)
out_topic = app.topic(_FAUST_IO_TOPICS["output"], partitions=1)

table = app.Table(
    _FAUST_IO_TOPICS["output"],
    default=None,
    partitions=1,
    changelog_topic=out_topic,
)


@app.agent(topic)
async def station_event(stations):
    async for envelope in stations:
        station = envelope.payload
        line_color = None
        if station.red:
            line_color = "red"
        elif station.blue:
            line_color = "blue"
        elif station.green:
            line_color = "green"

        transformed_station = TransformedStation(
            station_id=station.station_id,
            station_name=station.station_name,
            order=station.order,
            line=line_color,
        )

        table[transformed_station.station_id] = transformed_station
        logger.info(f"Transformed Station: {transformed_station}")


if __name__ == "__main__":
    app.main()
