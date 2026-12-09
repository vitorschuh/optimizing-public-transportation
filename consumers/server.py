"""Defines a Tornado Server that consumes Kafka Event data for display."""

import logging
import logging.config
import sys
from pathlib import Path
from typing import Any

import tornado.ioloop
import tornado.template
import tornado.web

# Import logging before models to ensure configuration is picked up
logging.config.fileConfig(f"{Path(__file__).parent}/logging.ini")

import topic_check  # noqa: E402
from config import (  # noqa: E402
    ARRIVALS_TOPIC_PATTERN,
    SERVER_PORT,
    STATIONS_TABLE_TOPIC,
    TEMPLATES_DIR,
    TURNSTILE_SUMMARY_TOPIC,
    WEATHER_TOPIC,
)
from consumer import KafkaConsumer  # noqa: E402
from consumer_factory import ConsumerKind, create_consumer  # noqa: E402
from models import Lines, Weather  # noqa: E402

logger: logging.Logger = logging.getLogger(__name__)


class MainHandler(tornado.web.RequestHandler):
    """Renders the transit status page."""

    template_dir: tornado.template.Loader = tornado.template.Loader(str(TEMPLATES_DIR))
    template: tornado.template.Template = template_dir.load("status.html")

    def initialize(self, weather: Weather, lines: Lines) -> None:
        """Receive the models to render.

        Args:
            weather: Current weather model.
            lines: All train lines.
        """
        self.weather: Weather = weather
        self.lines: Lines = lines

    def get(self) -> None:
        """Respond to GET requests with the rendered status page."""
        logger.debug("rendering and writing handler template")
        self.write(
            MainHandler.template.generate(weather=self.weather, lines=self.lines)
        )


def check_prerequisites() -> None:
    """Exit if KSQL or Faust have not produced their topics yet."""
    required: list[tuple[str, str]] = [
        (
            TURNSTILE_SUMMARY_TOPIC,
            "Ensure that the KSQL Command has run successfully before running the web server!",
        ),
        (
            STATIONS_TABLE_TOPIC,
            "Ensure that Faust Streaming is running successfully before running the web server!",
        ),
    ]
    for topic, message in required:
        if not topic_check.topic_exists(topic):
            logger.fatal(message)
            sys.exit(1)


def build_consumers(weather: Weather, lines: Lines) -> list[KafkaConsumer]:
    """Create one consumer per topic shown on the page.

    Args:
        weather: Model updated by the weather topic.
        lines: Model updated by the station, arrival and turnstile topics.

    Returns:
        The consumers, not yet running.
    """
    return [
        create_consumer(WEATHER_TOPIC, weather.process_message, ConsumerKind.AVRO),
        create_consumer(STATIONS_TABLE_TOPIC, lines.process_message, ConsumerKind.JSON),
        create_consumer(
            ARRIVALS_TOPIC_PATTERN, lines.process_message, ConsumerKind.AVRO
        ),
        create_consumer(
            TURNSTILE_SUMMARY_TOPIC, lines.process_message, ConsumerKind.JSON
        ),
    ]


def run_server() -> None:
    """Run the Tornado server and begin Kafka consumption."""
    check_prerequisites()

    weather_model: Weather = Weather()
    lines: Lines = Lines()

    handler_args: dict[str, Any] = {"weather": weather_model, "lines": lines}
    application: tornado.web.Application = tornado.web.Application(
        [(r"/", MainHandler, handler_args)]
    )
    application.listen(SERVER_PORT)

    consumers: list[KafkaConsumer] = build_consumers(weather_model, lines)

    try:
        logger.info(
            "Open a web browser to http://localhost:%s to see the Transit Status Page",
            SERVER_PORT,
        )
        loop: tornado.ioloop.IOLoop = tornado.ioloop.IOLoop.current()
        for consumer in consumers:
            loop.spawn_callback(consumer.consume)
        loop.start()
    except KeyboardInterrupt:
        logger.info("shutting down server")
        tornado.ioloop.IOLoop.current().stop()
        for consumer in consumers:
            consumer.close()


if __name__ == "__main__":
    run_server()
