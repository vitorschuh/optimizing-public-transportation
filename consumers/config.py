"""Central configuration for the consumers: endpoints, topics and server."""

from pathlib import Path
from typing import Final

BASE_DIR: Final[Path] = Path(__file__).parent
TEMPLATES_DIR: Final[Path] = BASE_DIR / "templates"

BOOTSTRAP_SERVERS: Final[str] = "PLAINTEXT://localhost:9092"
FAUST_BROKER: Final[str] = "kafka://localhost:9092"
SCHEMA_REGISTRY_URL: Final[str] = "http://localhost:8081"
KSQL_URL: Final[str] = "http://localhost:8088"
SERVER_PORT: Final[int] = 8888

# Topic naming convention: org.{city}.{agency}.{domain}.{name}
TOPIC_PREFIX: Final[str] = "org.chicago.cta"
STATION_TOPIC_MARKER: Final[str] = f"{TOPIC_PREFIX}.station"
ARRIVALS_TOPIC_PREFIX: Final[str] = f"{TOPIC_PREFIX}.station.arrivals."
ARRIVALS_TOPIC_PATTERN: Final[str] = f"^{ARRIVALS_TOPIC_PREFIX}"
WEATHER_TOPIC: Final[str] = f"{TOPIC_PREFIX}.weather.v1"
TURNSTILE_TOPIC: Final[str] = f"{TOPIC_PREFIX}.turnstile.entries.v1"
CONNECT_STATIONS_TOPIC: Final[str] = f"{TOPIC_PREFIX}.connect.stations"
STATIONS_TABLE_TOPIC: Final[str] = f"{TOPIC_PREFIX}.stations.table.v1"
# Created by KSQL, so its name is fixed by the table definition
TURNSTILE_SUMMARY_TOPIC: Final[str] = "TURNSTILE_SUMMARY"
