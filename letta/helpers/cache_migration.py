"""
Helper utilities for migrating between Redis and Valkey configurations.
"""

import os
from typing import Dict, Optional

from letta.log import get_logger
from letta.settings import settings

logger = get_logger(__name__)


def detect_cache_backend() -> str:
    """
    Auto-detect the appropriate cache backend based on environment variables.
    
    Returns:
        str: 'valkey', 'redis', or 'none'
    """
    # Check for explicit backend setting
    if hasattr(settings, 'cache_backend') and settings.cache_backend:
        return settings.cache_backend.lower()
    
    # Auto-detect based on available configuration
    if settings.valkey_host or os.getenv('LETTA_VALKEY_HOST'):
        return 'valkey'
    elif settings.redis_host or os.getenv('LETTA_REDIS_HOST'):
        return 'redis'
    else:
        return 'none'


def get_cache_connection_info() -> Dict[str, Optional[str]]:
    """
    Get connection information for the configured cache backend.
    
    Returns:
        Dict with connection details
    """
    backend = detect_cache_backend()
    
    if backend == 'valkey':
        return {
            'backend': 'valkey',
            'host': settings.valkey_host or settings.redis_host,
            'port': str(settings.valkey_port or settings.redis_port),
            'password': settings.valkey_password or settings.redis_password,
            'db': str(settings.valkey_db or settings.redis_db),
        }
    elif backend == 'redis':
        return {
            'backend': 'redis',
            'host': settings.redis_host,
            'port': str(settings.redis_port),
            'password': settings.redis_password,
            'db': str(settings.redis_db),
        }
    else:
        return {
            'backend': 'none',
            'host': None,
            'port': None,
            'password': None,
            'db': None,
        }


def validate_cache_config() -> bool:
    """
    Validate cache configuration and log warnings for common issues.
    
    Returns:
        bool: True if configuration is valid
    """
    backend = detect_cache_backend()
    
    if backend == 'none':
        logger.info("Cache backend disabled - caching and background streaming unavailable")
        return True
    
    info = get_cache_connection_info()
    
    if not info['host']:
        logger.warning(f"{backend.title()} backend selected but no host configured")
        return False
    
    if not info['port']:
        logger.warning(f"{backend.title()} backend selected but no port configured")
        return False
    
    logger.info(f"Cache backend: {backend.title()} at {info['host']}:{info['port']}")
    return True


def suggest_migration_from_redis_to_valkey() -> str:
    """
    Generate migration suggestions for moving from Redis to Valkey.
    
    Returns:
        str: Migration instructions
    """
    return """
Migration from Redis to Valkey:

1. Environment Variables:
   # Replace Redis settings
   LETTA_REDIS_HOST=localhost     → LETTA_VALKEY_HOST=localhost
   LETTA_REDIS_PORT=6379          → LETTA_VALKEY_PORT=6379
   LETTA_REDIS_PASSWORD=secret    → LETTA_VALKEY_PASSWORD=secret
   
   # Set backend preference
   LETTA_CACHE_BACKEND=valkey

2. Docker Compose:
   # Replace Redis service
   services:
     letta_cache:
       image: valkey/valkey:7.2-alpine  # Instead of redis:alpine
       ports:
         - "6379:6379"
       command: valkey-server --appendonly yes

3. Data Migration:
   # Valkey can read Redis RDB files directly
   # Copy Redis data directory to Valkey data directory
   # Or use MIGRATE command for live migration

4. Dependencies:
   pip install letta[valkey]  # Same as letta[redis] - protocol compatible
"""