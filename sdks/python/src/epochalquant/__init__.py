"""Official Python SDK for the EpochalQuant Business API."""

from epochalquant.client import EpochalQuantClient
from epochalquant.errors import (
    AuthenticationError,
    ConflictError,
    EpochalQuantError,
    NetworkError,
    NotFoundError,
    PermissionError,
    RateLimitError,
    ServerError,
    ValidationError,
)

from epochalquant.webhooks_verify import verify_signature

__all__ = [
    "EpochalQuantClient",
    "EpochalQuantError",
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
