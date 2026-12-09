"""Defines the CTA train model."""

import logging
from enum import IntEnum
from typing import Optional

logger: logging.Logger = logging.getLogger(__name__)


class Train:
    """A single CTA train."""

    Status = IntEnum("Status", "out_of_service in_service broken_down", start=0)

    def __init__(self, train_id: str, status: Optional[IntEnum]) -> None:
        """Create a train.

        Args:
            train_id: Identifier such as ``"BL001"``.
            status: Initial status; defaults to ``out_of_service``.
        """
        self.train_id: str = train_id
        self.status: IntEnum = (
            status if status is not None else Train.Status.out_of_service
        )

    def __str__(self) -> str:
        return f"Train ID {self.train_id} is {self.status.name.replace('_', ' ')}"

    def __repr__(self) -> str:
        return str(self)

    def broken(self) -> bool:
        """Return whether the train is broken down."""
        return self.status == Train.Status.broken_down
