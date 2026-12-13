"""Operation orchestration utilities.

Provides a small, canonical runner for lifecycle-aware operations and
durable activity logging.
"""

from .models import OperationContext, OperationOutcome
from .runner import OperationRunner

__all__ = [
    "OperationContext",
    "OperationOutcome",
    "OperationRunner",
]
