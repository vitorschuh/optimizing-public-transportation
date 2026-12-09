"""Producer base class providing common utilities and functionality."""

import logging
import time
from typing import Optional

from confluent_kafka.avro import AvroProducer
from avro.schema import Schema

from config import (
    BOOTSTRAP_SERVERS,
    DEFAULT_PARTITIONS,
    DEFAULT_REPLICAS,
    SCHEMA_REGISTRY_URL,
)
from models.topic_manager import TopicManager, topic_manager

logger: logging.Logger = logging.getLogger(__name__)


class Producer:
    """Defines and provides common functionality amongst Producers."""

    def __init__(
        self,
        topic_name: str,
        key_schema: Optional[Schema],
        value_schema: Optional[Schema] = None,
        num_partitions: int = DEFAULT_PARTITIONS,
        num_replicas: int = DEFAULT_REPLICAS,
        manager: TopicManager = topic_manager,
    ) -> None:
        """Initialize the producer and make sure its topic exists.

        Args:
            topic_name: Topic the producer writes to.
            key_schema: Avro schema of the message key.
            value_schema: Avro schema of the message value.
            num_partitions: Partitions used if the topic has to be created.
            num_replicas: Replicas used if the topic has to be created.
            manager: Component that creates the topic.
        """
        self.topic_name: str = topic_name
        self.key_schema: Optional[Schema] = key_schema
        self.value_schema: Optional[Schema] = value_schema
        self.num_partitions: int = num_partitions
        self.num_replicas: int = num_replicas

        self.broker_properties: dict[str, str] = {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "schema.registry.url": SCHEMA_REGISTRY_URL,
        }

        manager.ensure_topic(self.topic_name, self.num_partitions, self.num_replicas)

        self.producer: AvroProducer = AvroProducer(
            self.broker_properties,
            default_key_schema=self.key_schema,
            default_value_schema=self.value_schema,
        )

    @staticmethod
    def time_millis() -> int:
        """Return the current time in milliseconds since the epoch."""
        return int(round(time.time() * 1000))

    def close(self) -> None:
        """Flush pending messages before the producer exits."""
        try:
            self.producer.flush()
        except Exception as error:
            logger.error("Error occurred while sending remaining messages: %s", error)
