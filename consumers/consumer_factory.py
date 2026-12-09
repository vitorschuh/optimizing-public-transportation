"""Factory that builds the consumers used by the web server."""

from enum import Enum

from consumer import KafkaConsumer, MessageHandler


class ConsumerKind(Enum):
    """Serialization format of a topic."""

    AVRO = "avro"
    JSON = "json"


def create_consumer(
    topic_name_pattern: str, handler: MessageHandler, kind: ConsumerKind
) -> KafkaConsumer:
    """Create a consumer that reads a topic from the beginning.

    Args:
        topic_name_pattern: Topic name, or a regex starting with ``^``.
        handler: Called with every message received.
        kind: Whether the topic holds Avro (via Schema Registry) or JSON.

    Returns:
        A configured, subscribed consumer.
    """
    return KafkaConsumer(
        topic_name_pattern,
        handler,
        is_avro=kind is ConsumerKind.AVRO,
        offset_earliest=True,
    )
