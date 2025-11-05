"""
Valkey GLIDE client implementation for high-performance caching and streaming.
"""

import asyncio
import json
from functools import wraps
from typing import Any, Dict, List, Optional, Set, Union

from letta.constants import REDIS_EXCLUDE, REDIS_INCLUDE, REDIS_SET_DEFAULT_VAL
from letta.log import get_logger
from letta.settings import settings

try:
    from glide import (
        BaseClientConfiguration,
        GlideClient,
        GlideClusterClient,
        NodeAddress,
        TlsMode,
    )
    from glide.async_commands.core import ConditionalChange
    from glide.constants import OK
    from glide.exceptions import GlideError
    
    GLIDE_AVAILABLE = True
except ImportError:
    GlideError = Exception
    GlideClient = None
    GlideClusterClient = None
    BaseClientConfiguration = None
    NodeAddress = None
    TlsMode = None
    ConditionalChange = None
    OK = "OK"
    GLIDE_AVAILABLE = False

logger = get_logger(__name__)

_valkey_client_instance = None


class AsyncValkeyClient:
    """Async Valkey client using GLIDE with connection pooling and error handling"""

    def __init__(
        self,
        host: str = "localhost",
        port: int = 6379,
        password: Optional[str] = None,
        db: int = 0,
        tls: bool = False,
        cluster_mode: bool = False,
        request_timeout: int = 5000,  # milliseconds
        connection_timeout: int = 5000,  # milliseconds
        max_reconnect_attempts: int = 3,
    ):
        """
        Initialize Valkey GLIDE client.

        Args:
            host: Valkey server hostname
            port: Valkey server port
            password: Valkey password if required
            db: Database number (ignored in cluster mode)
            tls: Enable TLS connection
            cluster_mode: Use cluster client
            request_timeout: Request timeout in milliseconds
            connection_timeout: Connection timeout in milliseconds
            max_reconnect_attempts: Maximum reconnection attempts
        """
        self.host = host
        self.port = port
        self.password = password
        self.db = db
        self.tls = tls
        self.cluster_mode = cluster_mode
        self.request_timeout = request_timeout
        self.connection_timeout = connection_timeout
        self.max_reconnect_attempts = max_reconnect_attempts
        
        self._client = None
        self._lock = asyncio.Lock()

    async def get_client(self):
        """Get or create Valkey GLIDE client instance."""
        if self._client is None:
            async with self._lock:
                if self._client is None:
                    await self._create_client()
        return self._client

    async def _create_client(self):
        """Create Valkey GLIDE client based on configuration."""
        if not GLIDE_AVAILABLE:
            raise ImportError("valkey-glide is not installed. Install with: pip install valkey-glide")

        # Configure node addresses
        addresses = [NodeAddress(host=self.host, port=self.port)]
        
        # Base configuration
        config = BaseClientConfiguration(
            addresses=addresses,
            request_timeout=self.request_timeout,
            connection_timeout=self.connection_timeout,
            max_reconnect_attempts=self.max_reconnect_attempts,
        )
        
        # Add authentication if provided
        if self.password:
            config.credentials = {"password": self.password}
        
        # Configure TLS
        if self.tls:
            config.tls_mode = TlsMode.Secure
        
        # Create appropriate client
        if self.cluster_mode:
            self._client = await GlideClusterClient.create(config)
            logger.debug("Created Valkey GLIDE cluster client")
        else:
            # Add database selection for standalone mode
            if self.db != 0:
                config.database_id = self.db
            self._client = await GlideClient.create(config)
            logger.debug(f"Created Valkey GLIDE standalone client (db: {self.db})")

    async def close(self):
        """Close Valkey connection and cleanup."""
        if self._client:
            await self._client.close()
            self._client = None

    async def __aenter__(self):
        """Async context manager entry."""
        await self.get_client()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        await self.close()

    # Health check and connection management
    async def ping(self) -> bool:
        """Check if Valkey is accessible."""
        try:
            client = await self.get_client()
            result = await client.ping()
            return result == "PONG"
        except GlideError as e:
            logger.exception(f"Valkey ping failed: {e}")
            return False

    async def wait_for_ready(self, timeout: int = 30, interval: float = 0.5):
        """Wait for Valkey to be ready."""
        start_time = asyncio.get_event_loop().time()
        while (asyncio.get_event_loop().time() - start_time) < timeout:
            if await self.ping():
                return
            await asyncio.sleep(interval)
        raise ConnectionError(f"Valkey not ready after {timeout} seconds")

    # Retry decorator for resilience
    def with_retry(max_attempts: int = 3, delay: float = 0.1):
        """Decorator to retry Valkey operations on failure."""
        def decorator(func):
            @wraps(func)
            async def wrapper(self, *args, **kwargs):
                last_error = None
                for attempt in range(max_attempts):
                    try:
                        return await func(self, *args, **kwargs)
                    except (ConnectionError, TimeoutError, GlideError) as e:
                        last_error = e
                        if attempt < max_attempts - 1:
                            await asyncio.sleep(delay * (2**attempt))
                        logger.warning(f"Retry {attempt + 1}/{max_attempts} for {func.__name__}: {e}")
                raise last_error
            return wrapper
        return decorator

    # Basic operations with error handling
    @with_retry()
    async def get(self, key: str, default: Any = None) -> Any:
        """Get value by key."""
        try:
            client = await self.get_client()
            result = await client.get(key)
            return result if result is not None else default
        except GlideError:
            return default

    @with_retry()
    async def set(
        self,
        key: str,
        value: Union[str, int, float],
        ex: Optional[int] = None,
        px: Optional[int] = None,
        nx: bool = False,
        xx: bool = False,
    ) -> bool:
        """Set key-value with options."""
        client = await self.get_client()
        
        # Build options
        options = {}
        if ex is not None:
            options["expiry_seconds"] = ex
        elif px is not None:
            options["expiry_milliseconds"] = px
            
        if nx:
            options["conditional_set"] = ConditionalChange.ONLY_IF_DOES_NOT_EXIST
        elif xx:
            options["conditional_set"] = ConditionalChange.ONLY_IF_EXISTS
        
        result = await client.set(key, str(value), **options)
        return result == OK

    @with_retry()
    async def delete(self, *keys: str) -> int:
        """Delete one or more keys."""
        client = await self.get_client()
        return await client.delete(list(keys))

    @with_retry()
    async def exists(self, *keys: str) -> int:
        """Check if keys exist."""
        client = await self.get_client()
        return await client.exists(list(keys))

    # Set operations
    async def sadd(self, key: str, *members: Union[str, int, float]) -> int:
        """Add members to set."""
        client = await self.get_client()
        return await client.sadd(key, [str(m) for m in members])

    async def smembers(self, key: str) -> Set[str]:
        """Get all set members."""
        client = await self.get_client()
        result = await client.smembers(key)
        return set(result) if result else set()

    @with_retry()
    async def smismember(self, key: str, values: Union[List[Any], Any]) -> Union[List[int], int]:
        """Check if values are members of set."""
        try:
            client = await self.get_client()
            if isinstance(values, list):
                result = await client.smismember(key, [str(v) for v in values])
                return [1 if r else 0 for r in result]
            else:
                result = await client.sismember(key, str(values))
                return 1 if result else 0
        except GlideError:
            return [0] * len(values) if isinstance(values, list) else 0

    async def srem(self, key: str, *members: Union[str, int, float]) -> int:
        """Remove members from set."""
        client = await self.get_client()
        return await client.srem(key, [str(m) for m in members])

    async def scard(self, key: str) -> int:
        """Get set cardinality."""
        client = await self.get_client()
        return await client.scard(key)

    # Atomic operations
    async def incr(self, key: str) -> int:
        """Increment key value."""
        client = await self.get_client()
        return await client.incr(key)

    async def decr(self, key: str) -> int:
        """Decrement key value."""
        client = await self.get_client()
        return await client.decr(key)

    # Stream operations
    @with_retry()
    async def xadd(self, stream: str, fields: Dict[str, Any], id: str = "*", maxlen: Optional[int] = None, approximate: bool = True) -> str:
        """Add entry to a stream."""
        client = await self.get_client()
        
        # Convert fields to string format
        field_pairs = []
        for k, v in fields.items():
            field_pairs.extend([str(k), str(v)])
        
        options = {}
        if maxlen is not None:
            options["trim"] = {"method": "maxlen", "threshold": maxlen, "exact": not approximate}
        
        return await client.xadd(stream, field_pairs, stream_id=id, **options)

    @with_retry()
    async def xread(self, streams: Dict[str, str], count: Optional[int] = None, block: Optional[int] = None) -> List[Dict]:
        """Read from streams."""
        client = await self.get_client()
        
        # Convert streams dict to list format expected by GLIDE
        stream_keys_and_ids = []
        for stream_name, stream_id in streams.items():
            stream_keys_and_ids.extend([stream_name, stream_id])
        
        options = {}
        if count is not None:
            options["count"] = count
        if block is not None:
            options["block_ms"] = block
        
        result = await client.xread(stream_keys_and_ids, **options)
        return result if result else []

    @with_retry()
    async def xrange(self, stream: str, start: str = "-", end: str = "+", count: Optional[int] = None) -> List[tuple]:
        """Read range of entries from a stream."""
        client = await self.get_client()
        
        options = {}
        if count is not None:
            options["count"] = count
        
        result = await client.xrange(stream, start, end, **options)
        return result if result else []

    @with_retry()
    async def xrevrange(self, stream: str, start: str = "+", end: str = "-", count: Optional[int] = None) -> List[tuple]:
        """Read range of entries from a stream in reverse order."""
        client = await self.get_client()
        
        options = {}
        if count is not None:
            options["count"] = count
        
        result = await client.xrevrange(stream, start, end, **options)
        return result if result else []

    @with_retry()
    async def xlen(self, stream: str) -> int:
        """Get the length of a stream."""
        client = await self.get_client()
        return await client.xlen(stream)

    @with_retry()
    async def xdel(self, stream: str, *ids: str) -> int:
        """Delete entries from a stream."""
        client = await self.get_client()
        return await client.xdel(stream, list(ids))

    @with_retry()
    async def xtrim(self, stream: str, maxlen: int, approximate: bool = True) -> int:
        """Trim a stream to a maximum length."""
        client = await self.get_client()
        
        trim_options = {
            "method": "maxlen",
            "threshold": maxlen,
            "exact": not approximate
        }
        
        return await client.xtrim(stream, trim_options)

    # Inclusion/exclusion logic (same as Redis implementation)
    async def check_inclusion_and_exclusion(self, member: str, group: str) -> bool:
        exclude_key = self._get_group_exclusion_key(group)
        include_key = self._get_group_inclusion_key(group)
        
        if await self.exists(exclude_key) and await self.scard(exclude_key) > 1:
            return bool(await self.smismember(exclude_key, member))
        
        if await self.exists(include_key) and await self.scard(include_key) > 1:
            return bool(await self.smismember(include_key, member))
        
        return True

    async def create_inclusion_exclusion_keys(self, group: str) -> None:
        await self.sadd(self._get_group_inclusion_key(group), REDIS_SET_DEFAULT_VAL)
        await self.sadd(self._get_group_exclusion_key(group), REDIS_SET_DEFAULT_VAL)

    @staticmethod
    def _get_group_inclusion_key(group: str) -> str:
        return f"{group}:{REDIS_INCLUDE}"

    @staticmethod
    def _get_group_exclusion_key(group: str) -> str:
        return f"{group}:{REDIS_EXCLUDE}"


class NoopAsyncValkeyClient(AsyncValkeyClient):
    """No-op Valkey client for when Valkey is not available."""
    
    def __init__(self):
        pass

    async def set(self, key: str, value: Union[str, int, float], **kwargs) -> bool:
        return False

    async def get(self, key: str, default: Any = None) -> Any:
        return default

    async def exists(self, *keys: str) -> int:
        return 0

    async def sadd(self, key: str, *members: Union[str, int, float]) -> int:
        return 0

    async def smismember(self, key: str, values: Union[List[Any], Any]) -> Union[List[int], int]:
        return [0] * len(values) if isinstance(values, list) else 0

    async def delete(self, *keys: str) -> int:
        return 0

    async def check_inclusion_and_exclusion(self, member: str, group: str) -> bool:
        return False

    async def create_inclusion_exclusion_keys(self, group: str) -> None:
        return None

    async def scard(self, key: str) -> int:
        return 0

    async def smembers(self, key: str) -> Set[str]:
        return set()

    async def srem(self, key: str, *members: Union[str, int, float]) -> int:
        return 0

    # Stream operations
    async def xadd(self, stream: str, fields: Dict[str, Any], **kwargs) -> str:
        return ""

    async def xread(self, streams: Dict[str, str], **kwargs) -> List[Dict]:
        return []

    async def xrange(self, stream: str, start: str = "-", end: str = "+", **kwargs) -> List[tuple]:
        return []

    async def xrevrange(self, stream: str, start: str = "+", end: str = "-", **kwargs) -> List[tuple]:
        return []

    async def xlen(self, stream: str) -> int:
        return 0

    async def xdel(self, stream: str, *ids: str) -> int:
        return 0

    async def xtrim(self, stream: str, maxlen: int, **kwargs) -> int:
        return 0

    async def ping(self) -> bool:
        return False

    async def close(self):
        pass


async def get_valkey_client() -> AsyncValkeyClient:
    """Get Valkey GLIDE client with automatic fallback to noop client."""
    global _valkey_client_instance
    if _valkey_client_instance is None:
        try:
            # Check if Valkey is configured
            if settings.valkey_host is None:
                logger.info("Valkey not configured, using noop client")
                _valkey_client_instance = NoopAsyncValkeyClient()
            else:
                _valkey_client_instance = AsyncValkeyClient(
                    host=settings.valkey_host,
                    port=settings.valkey_port,
                    password=settings.valkey_password,
                    db=settings.valkey_db,
                    tls=settings.valkey_tls,
                    cluster_mode=settings.valkey_cluster_mode,
                )
                await _valkey_client_instance.wait_for_ready(timeout=5)
                logger.info(f"Valkey GLIDE client initialized at {settings.valkey_host}:{settings.valkey_port}")
        except Exception as e:
            logger.warning(f"Failed to initialize Valkey GLIDE: {e}")
            _valkey_client_instance = NoopAsyncValkeyClient()
    return _valkey_client_instance