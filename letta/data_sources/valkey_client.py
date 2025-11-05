"""
Valkey client implementation - Redis-compatible with future Valkey-specific features.
"""

from typing import Optional

from letta.data_sources.redis_client import AsyncRedisClient, NoopAsyncRedisClient
from letta.log import get_logger
from letta.settings import settings

logger = get_logger(__name__)

# For now, Valkey client extends Redis client due to protocol compatibility
class AsyncValkeyClient(AsyncRedisClient):
    """
    Valkey client that extends Redis client.
    
    Currently identical to Redis client due to protocol compatibility.
    This class exists to enable future Valkey-specific features.
    """
    
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        logger.debug("Initialized Valkey client (Redis-compatible mode)")
    
    # Future Valkey-specific methods can be added here
    # async def valkey_specific_feature(self):
    #     """Example of future Valkey-only functionality."""
    #     pass


async def get_cache_client() -> AsyncRedisClient:
    """
    Get appropriate cache client based on configuration.
    
    Returns:
        AsyncRedisClient: Redis, Valkey, or Noop client based on settings
    """
    backend = settings.cache_backend.lower()
    
    if backend == "none":
        logger.info("Cache backend disabled")
        return NoopAsyncRedisClient()
    
    # Determine connection settings
    if backend == "valkey" and settings.valkey_host:
        host = settings.valkey_host
        port = settings.valkey_port
        password = settings.valkey_password
        db = settings.valkey_db
        client_class = AsyncValkeyClient
        backend_name = "Valkey"
    elif settings.redis_host:
        host = settings.redis_host
        port = settings.redis_port
        password = settings.redis_password
        db = settings.redis_db
        client_class = AsyncRedisClient
        backend_name = "Redis"
    else:
        logger.info("No cache backend configured, using noop client")
        return NoopAsyncRedisClient()
    
    try:
        client = client_class(
            host=host,
            port=port,
            password=password,
            db=db,
        )
        await client.wait_for_ready(timeout=5)
        logger.info(f"{backend_name} client initialized at {host}:{port}")
        return client
    except Exception as e:
        logger.warning(f"Failed to initialize {backend_name}: {e}")
        return NoopAsyncRedisClient()