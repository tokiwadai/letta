"""
Unified cache client factory for Redis and Valkey backends.
"""

from typing import Union

from letta.log import get_logger
from letta.settings import settings

logger = get_logger(__name__)

# Import clients
try:
    from letta.data_sources.redis_client import AsyncRedisClient, NoopAsyncRedisClient, get_redis_client
    REDIS_AVAILABLE = True
except ImportError:
    AsyncRedisClient = None
    NoopAsyncRedisClient = None
    get_redis_client = None
    REDIS_AVAILABLE = False

try:
    from letta.data_sources.valkey_client import AsyncValkeyClient, NoopAsyncValkeyClient, get_valkey_client
    VALKEY_AVAILABLE = True
except ImportError:
    AsyncValkeyClient = None
    NoopAsyncValkeyClient = None
    get_valkey_client = None
    VALKEY_AVAILABLE = False


# Type alias for cache clients
CacheClient = Union[AsyncRedisClient, AsyncValkeyClient, NoopAsyncRedisClient, NoopAsyncValkeyClient]


async def get_cache_client() -> CacheClient:
    """
    Get the appropriate cache client based on configuration.
    
    Returns:
        CacheClient: Redis, Valkey, or Noop client based on settings
    """
    backend = getattr(settings, 'cache_backend', 'redis').lower()
    
    if backend == 'none':
        logger.info("Cache backend disabled")
        return NoopAsyncRedisClient() if REDIS_AVAILABLE else NoopAsyncValkeyClient()
    
    elif backend == 'valkey':
        if not VALKEY_AVAILABLE:
            logger.warning("Valkey backend requested but valkey-glide not installed. Install with: pip install letta[valkey]")
            # Fallback to Redis if available
            if REDIS_AVAILABLE and settings.redis_host:
                logger.info("Falling back to Redis client")
                return await get_redis_client()
            else:
                logger.info("No cache backend available, using noop client")
                return NoopAsyncRedisClient() if REDIS_AVAILABLE else NoopAsyncValkeyClient()
        
        if not settings.valkey_host:
            logger.warning("Valkey backend selected but no host configured")
            # Fallback to Redis if available
            if REDIS_AVAILABLE and settings.redis_host:
                logger.info("Falling back to Redis client")
                return await get_redis_client()
            else:
                return NoopAsyncValkeyClient()
        
        return await get_valkey_client()
    
    elif backend == 'redis':
        if not REDIS_AVAILABLE:
            logger.warning("Redis backend requested but redis not installed. Install with: pip install letta[redis]")
            # Fallback to Valkey if available
            if VALKEY_AVAILABLE and settings.valkey_host:
                logger.info("Falling back to Valkey client")
                return await get_valkey_client()
            else:
                logger.info("No cache backend available, using noop client")
                return NoopAsyncValkeyClient() if VALKEY_AVAILABLE else NoopAsyncRedisClient()
        
        if not settings.redis_host:
            logger.warning("Redis backend selected but no host configured")
            # Fallback to Valkey if available
            if VALKEY_AVAILABLE and settings.valkey_host:
                logger.info("Falling back to Valkey client")
                return await get_valkey_client()
            else:
                return NoopAsyncRedisClient()
        
        return await get_redis_client()
    
    else:
        logger.warning(f"Unknown cache backend '{backend}', using noop client")
        return NoopAsyncRedisClient() if REDIS_AVAILABLE else NoopAsyncValkeyClient()


def get_cache_backend_info() -> dict:
    """
    Get information about the configured cache backend.
    
    Returns:
        dict: Backend configuration information
    """
    backend = getattr(settings, 'cache_backend', 'redis').lower()
    
    info = {
        'backend': backend,
        'redis_available': REDIS_AVAILABLE,
        'valkey_available': VALKEY_AVAILABLE,
    }
    
    if backend == 'valkey' and settings.valkey_host:
        info.update({
            'host': settings.valkey_host,
            'port': settings.valkey_port,
            'tls': settings.valkey_tls,
            'cluster_mode': settings.valkey_cluster_mode,
            'configured': True,
        })
    elif backend == 'redis' and settings.redis_host:
        info.update({
            'host': settings.redis_host,
            'port': settings.redis_port,
            'configured': True,
        })
    else:
        info['configured'] = False
    
    return info