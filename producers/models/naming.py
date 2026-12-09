"""Naming helpers shared by the producers."""

from config import ARRIVALS_TOPIC_PREFIX


def slugify(name: str) -> str:
    """Turn a station name into a string that is safe to use in a topic name.

    Args:
        name: Human readable name, e.g. ``"O'Hare Airport"``.

    Returns:
        The lower-case, underscore-separated name, e.g. ``"ohare_airport"``.
    """
    return (
        name.lower()
        .replace("/", "_and_")
        .replace(" ", "_")
        .replace("-", "_")
        .replace("'", "")
    )


def arrivals_topic_for(station_name: str) -> str:
    """Return the arrivals topic of a station.

    Args:
        station_name: Human readable station name.

    Returns:
        The topic name, e.g. ``"org.chicago.cta.station.arrivals.ohare_airport"``.
    """
    return f"{ARRIVALS_TOPIC_PREFIX}.{slugify(station_name)}"
