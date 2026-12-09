"""Central configuration for the producers: endpoints, topic names and paths."""

from pathlib import Path
from typing import Final

BASE_DIR: Final[Path] = Path(__file__).parent
DATA_DIR: Final[Path] = BASE_DIR / "data"
SCHEMAS_DIR: Final[Path] = BASE_DIR / "models" / "schemas"

BOOTSTRAP_SERVERS: Final[str] = "PLAINTEXT://localhost:9092"
SCHEMA_REGISTRY_URL: Final[str] = "http://localhost:8081"
REST_PROXY_URL: Final[str] = "http://localhost:8082"
KAFKA_CONNECT_URL: Final[str] = "http://localhost:8083/connectors"

# Topic naming convention: org.{city}.{agency}.{domain}.{name}
TOPIC_PREFIX: Final[str] = "org.chicago.cta"
ARRIVALS_TOPIC_PREFIX: Final[str] = f"{TOPIC_PREFIX}.station.arrivals"
TURNSTILE_TOPIC: Final[str] = f"{TOPIC_PREFIX}.turnstile.entries.v1"
WEATHER_TOPIC: Final[str] = f"{TOPIC_PREFIX}.weather.v1"
# Must not start with "org.chicago.cta.station": the consumers use that
# substring to recognise arrival topics.
CONNECT_TOPIC_PREFIX: Final[str] = f"{TOPIC_PREFIX}.connect."

DEFAULT_PARTITIONS: Final[int] = 1
DEFAULT_REPLICAS: Final[int] = 1
