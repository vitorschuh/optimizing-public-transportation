"""Checks whether Kafka topics exist."""

from confluent_kafka.admin import AdminClient, ClusterMetadata

from config import BOOTSTRAP_SERVERS


def topic_exists(topic: str) -> bool:
    """Check whether the given topic exists in Kafka.

    Args:
        topic: Topic name.

    Returns:
        ``True`` if the broker knows the topic.
    """
    client: AdminClient = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    metadata: ClusterMetadata = client.list_topics(timeout=5)
    return topic in set(metadata.topics)
