"""Official Python SDK for the Agon Trade Business API."""

from agontrade.client import AgonTradeClient
from agontrade.errors import (
    AuthenticationError,
    ConflictError,
    AgonTradeError,
    NetworkError,
    NotFoundError,
    PermissionError,
    RateLimitError,
    ServerError,
    ValidationError,
)

from agontrade.webhooks_verify import verify_signature

__all__ = [
    "AgonTradeClient",
    "AgonTradeError",
    "AuthenticationError",
    "PermissionError",
    "NotFoundError",
    "ConflictError",
    "ValidationError",
    "RateLimitError",
    "ServerError",
    "NetworkError",
    "verify_signature",
]

__version__ = "0.1.0"
