"""Creation of Kafka topics, kept apart from the producing logic."""

import logging

from confluent_kafka.admin import AdminClient, NewTopic

from config import BOOTSTRAP_SERVERS

logger: logging.Logger = logging.getLogger(__name__)


class TopicManager:
    """Creates topics on demand and remembers the ones it already handled."""

    def __init__(self, bootstrap_servers: str = BOOTSTRAP_SERVERS) -> None:
        """Initialize the manager.

        Args:
            bootstrap_servers: Address of the Kafka broker.
        """
        self._bootstrap_servers: str = bootstrap_servers
        self._known_topics: set[str] = set()

    def ensure_topic(self, name: str, num_partitions: int, num_replicas: int) -> None:
        """Create the topic unless it is already known or already exists.

        Args:
            name: Topic name.
            num_partitions: Number of partitions for a new topic.
            num_replicas: Replication factor for a new topic.
        """
        if name in self._known_topics:
            return

        admin_client = AdminClient({"bootstrap.servers": self._bootstrap_servers})
        if name in admin_client.list_topics(timeout=5).topics:
            logger.info("Topic already exists: %s", name)
        else:
            self._create(admin_client, name, num_partitions, num_replicas)
        self._known_topics.add(name)

    @staticmethod
    def _create(
        admin_client: AdminClient, name: str, num_partitions: int, num_replicas: int
    ) -> None:
        """Create a topic and log the outcome.

        Args:
            admin_client: Client used to talk to the broker.
            name: Topic name.
            num_partitions: Number of partitions.
            num_replicas: Replication factor.
        """
        new_topic = NewTopic(
            name, num_partitions=num_partitions, replication_factor=num_replicas
        )
        for topic, future in admin_client.create_topics([new_topic]).items():
            try:
                future.result()
                logger.info("Topic created successfully: %s", topic)
            except Exception as error:
                logger.error("Error occurred while creating topic %s: %s", topic, error)


# Shared by every producer so a topic is checked only once per process.
topic_manager: TopicManager = TopicManager()
