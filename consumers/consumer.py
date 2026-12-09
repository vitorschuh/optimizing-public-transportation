"""Defines core consumer functionality."""

import logging
from typing import Any, Callable, Optional, Union

import confluent_kafka
from confluent_kafka import Consumer, Message, TopicPartition
from confluent_kafka.avro import AvroConsumer
from confluent_kafka.avro.serializer import SerializerError
from tornado import gen

from config import BOOTSTRAP_SERVERS, SCHEMA_REGISTRY_URL

logger: logging.Logger = logging.getLogger(__name__)

MessageHandler = Callable[[Message], None]


class KafkaConsumer:
    """Consumes a topic (or topic pattern) and hands each message to a handler."""

    def __init__(
        self,
        topic_name_pattern: str,
        message_handler: MessageHandler,
        is_avro: bool = True,
        offset_earliest: bool = False,
        sleep_secs: float = 1.0,
        consume_timeout: float = 0.1,
    ) -> None:
        """Create a consumer for asynchronous use.

        Args:
            topic_name_pattern: Topic name, or a regex starting with ``^``.
            message_handler: Called with every message received.
            is_avro: Use the Avro deserializer (Schema Registry) when true,
                a plain consumer otherwise.
            offset_earliest: Start from the beginning of the topic.
            sleep_secs: Pause between polling rounds.
            consume_timeout: Seconds to wait for a message on each poll.
        """
        self.topic_name_pattern: str = topic_name_pattern
        self.message_handler: MessageHandler = message_handler
        self.sleep_secs: float = sleep_secs
        self.consume_timeout: float = consume_timeout
        self.offset_earliest: bool = offset_earliest

        self.broker_properties: dict[str, Any] = {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": topic_name_pattern,
            "auto.offset.reset": "earliest" if offset_earliest else "latest",
            # Pick up topics created after startup (arrivals pattern)
            "topic.metadata.refresh.interval.ms": 10000,
        }

        self.consumer: Union[AvroConsumer, Consumer]
        if is_avro:
            self.broker_properties["schema.registry.url"] = SCHEMA_REGISTRY_URL
            self.consumer = AvroConsumer(self.broker_properties)
        else:
            self.consumer = Consumer(self.broker_properties)

        self.consumer.subscribe([self.topic_name_pattern], on_assign=self.on_assign)

    def on_assign(
        self,
        consumer: Union[AvroConsumer, Consumer],
        partitions: list[TopicPartition],
    ) -> None:
        """Rewind the assigned partitions when reading from the beginning.

        Args:
            consumer: Consumer receiving the assignment.
            partitions: Partitions assigned to it.
        """
        if self.offset_earliest:
            for partition in partitions:
                partition.offset = confluent_kafka.OFFSET_BEGINNING

        logger.info("partitions assigned for %s", self.topic_name_pattern)
        consumer.assign(partitions)

    async def consume(self) -> None:
        """Consume messages forever, yielding to the event loop between rounds."""
        while True:
            num_results: int = 1
            while num_results > 0:
                num_results = self._consume()
            await gen.sleep(self.sleep_secs)

    def _consume(self) -> int:
        """Poll once and dispatch the message.

        Returns:
            ``1`` if a message was received and should be followed by another
            poll, ``0`` otherwise.
        """
        try:
            kafka_message: Optional[Message] = self.consumer.poll(self.consume_timeout)
        except SerializerError as error:
            logger.error("Message deserialization failed: %s", error)
            return 1

        if kafka_message is None:
            return 0
        if kafka_message.error() is not None:
            logger.error("Error consuming message: %s", kafka_message.error())
            return 0

        try:
            self.message_handler(kafka_message)
            return 1
        except Exception as error:
            logger.error("Error processing message: %s", error)
            return 0

    def close(self) -> None:
        """Close the underlying Kafka consumer."""
        self.consumer.close()
        logger.info("Closing consumer")
