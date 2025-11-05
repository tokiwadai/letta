# Letta Redis Architecture

## Overview
Redis serves as an optional memory cache and streaming infrastructure in Letta, providing performance optimization and background processing capabilities.

## Architecture Components

### 1. Redis Client Layer (`AsyncRedisClient`)
```
┌─────────────────────────────────────────────────────────────┐
│                    AsyncRedisClient                         │
├─────────────────────────────────────────────────────────────┤
│ • Connection pooling (max 50 connections)                   │
│ • Automatic retry mechanisms                                │
│ • Health checks and timeout handling                        │
│ • Graceful fallback to NoopAsyncRedisClient                 │
├─────────────────────────────────────────────────────────────┤
│ Operations:                                                 │
│ • Basic: get/set/delete/exists                              │
│ • Sets: sadd/smembers/srem/scard                            │
│ • Streams: xadd/xread/xrange/xlen/xtrim                     │
│ • Atomic: incr/decr                                         │
└─────────────────────────────────────────────────────────────┘
```

### 2. Configuration & Initialization
```
Settings (letta/settings.py)
├── redis_host: Optional[str] = None
├── redis_port: Optional[int] = 6379
└── Fallback Strategy:
    ├── If redis_host is None → NoopAsyncRedisClient
    ├── If connection fails → NoopAsyncRedisClient  
    └── If successful → AsyncRedisClient
```

### 3. Core Use Cases

#### A. Caching Layer (`@async_redis_cache`)
```
Function Execution Flow:
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Function      │───▶│  Check Redis    │───▶│   Cache Hit?    │
│   Called        │    │  Cache          │    │                 │
└─────────────────┘    └─────────────────┘    └─────────┬───────┘
                                                        │
                              ┌─────────────────────────┼─────────────────────────┐
                              │ YES                     │ NO                      │
                              ▼                         ▼                         │
                    ┌─────────────────┐      ┌─────────────────┐                  │
                    │  Return Cached  │      │  Execute        │                  │
                    │  Result         │      │  Function       │                  │
                    └─────────────────┘      └─────────┬───────┘                  │
                                                       │                          │
                                                       ▼                          │
                                             ┌─────────────────┐                  │
                                             │  Store Result   │                  │
                                             │  in Redis       │                  │
                                             │  (TTL: 600s)    │                  │
                                             └─────────────────┘                  │
                                                                                  │
    └─────────────────────────────────────────────────────────────────────────────┘

Examples:
• Embedding calculations: get_openai_embedding_async()
• File content retrieval (commented out in file_manager.py)
```

#### B. SSE Streaming Infrastructure
```
Background Streaming Architecture:

┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Client        │───▶│  Streaming      │───▶│   Agent Loop    │
│   Request       │    │  Service        │    │   Execution     │
│   (background)  │    │                 │    │                 │
└─────────────────┘    └─────────────────┘    └─────────┬───────┘
                                                        │
                                                        ▼
                                             ┌─────────────────┐
                                             │ RedisSSEStream  │
                                             │ Writer          │
                                             │ • Batching      │
                                             │ • TTL (3hrs)    │
                                             │ • Sequential ID │
                                             └─────────┬───────┘
                                                       │
                                                       ▼
                                             ┌─────────────────┐
                                             │ Redis Streams   │
                                             │ Key Pattern:    │
                                             │ sse:run:{id}    │
                                             └─────────┬───────┘
                                                       │
┌─────────────────┐    ┌─────────────────┐             │
│   Client        │◀───│ Redis SSE       │◀──────────--┘
│   Polling       │    │ Stream Reader   │
│   /runs/{id}/   │    │ • Cursor-based  │
│   stream        │    │ • Real-time     │
└─────────────────┘    └─────────────────┘
```

#### C. Run State Management
```
Agent Execution Tracking:
┌─────────────────┐
│ Agent Send      │
│ Message         │
└─────────┬───────┘
          │
          ▼
┌─────────────────┐    Redis Key: agent:send_message:run_id:{agent_id}
│ Store Run ID    │───▶ Value: {run_id}
│ in Redis        │    Purpose: Track active runs per agent
└─────────────────┘
```

### 4. Data Structures in Redis

#### Stream Entries (SSE Data)
```json
{
  "seq_id": 1,
  "data": "data: {\"message_type\":\"assistant_message\",\"content\":\"Hello\"}\n\n",
  "timestamp": 1699123456789,
  "complete": "false"
}
```

#### Cache Entries (Function Results)
```
Key Pattern: {prefix}:{generated_key}
Examples:
• "letta_cache:gpt-4:openai_endpoint:hello world" → embedding_vector
• "file_content:{file_id}:{org_id}:true:false" → file_content
```

#### Set Operations (Inclusion/Exclusion)
```
Group Management:
• "{group}:include" → Set of included members
• "{group}:exclude" → Set of excluded members
• Default value: "None" (placeholder)
```

### 5. Performance Features

#### Batching & Optimization
```
RedisSSEStreamWriter Features:
├── Batch Size: 50 chunks before flush
├── Time Interval: 0.5s automatic flush
├── Pipeline Operations: Multiple Redis commands in single round-trip
├── Stream Trimming: Max 10,000 entries per stream
└── TTL Management: 3-hour expiration on streams
```

#### Connection Management
```
Connection Pool:
├── Max Connections: 50
├── Health Check Interval: 30s
├── Socket Timeout: 5s
├── Retry on Timeout: Enabled
└── Decode Responses: UTF-8 strings
```

### 6. Fallback Strategy

```
Redis Availability Check:
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│ Application     │───▶│ Redis Config    │───▶│ Connection Test │
│ Startup         │    │ Check           │    │                 │
└─────────────────┘    └─────────────────┘    └─────────┬───────┘
                                                        │
                              ┌─────────────────────────┼─────────────────────────┐
                              │ SUCCESS                 │ FAILURE                 │
                              ▼                         ▼                         │
                    ┌─────────────────┐      ┌─────────────────┐                  │
                    │ AsyncRedisClient│      │ NoopAsyncRedis  │                  │
                    │ (Full Features) │      │ Client          │                  │
                    └─────────────────┘      │ (No-op Stubs)   │                  │
                                             └─────────────────┘                  │
                                                                                  │
    └─────────────────────────────────────────────────────────────────────────────┘

NoopAsyncRedisClient behavior:
• All operations return default/empty values
• No actual Redis interaction
• Application continues without caching/streaming
```

### 7. Integration Points

#### Service Layer Integration
```
StreamingService:
├── Redis client initialization
├── Background streaming validation
├── Run ID storage and tracking
└── Error handling for Redis unavailability

FileManager:
├── Caching decorators (commented out)
└── Future optimization opportunities

PassageManager:
├── Embedding result caching
└── Performance optimization for repeated queries
```

## Key Benefits

1. **Performance**: Caching reduces redundant computations (embeddings, file operations)
2. **Scalability**: Background streaming allows non-blocking agent interactions
3. **Reliability**: Graceful degradation when Redis is unavailable
4. **Recovery**: Cursor-based streaming supports client reconnection
5. **Resource Management**: TTL and trimming prevent unbounded growth

## Configuration Requirements

### Redis Configuration
```bash
# Environment Variables
LETTA_REDIS_HOST=localhost
LETTA_REDIS_PORT=6379
LETTA_REDIS_PASSWORD=optional_password
LETTA_REDIS_DB=0

# Optional Dependencies
pip install letta[redis]  # Installs redis>=6.2.0
```

### Valkey Configuration (Redis-Compatible)
```bash
# Valkey-specific settings (override Redis settings)
LETTA_VALKEY_HOST=localhost
LETTA_VALKEY_PORT=6379
LETTA_VALKEY_PASSWORD=optional_password
LETTA_VALKEY_DB=0

# Cache backend selection
LETTA_CACHE_BACKEND=valkey  # Options: redis, valkey, none

# Optional Dependencies
pip install letta[valkey]  # Uses same Redis client (Valkey is protocol-compatible)
```

### Deployment Examples

#### Docker Compose with Valkey
```yaml
services:
  letta_cache:
    image: valkey/valkey:7.2-alpine
    ports:
      - "6379:6379"
    volumes:
      - valkey_data:/data
    command: valkey-server --appendonly yes
    
  letta_server:
    image: letta/letta:latest
    environment:
      - LETTA_VALKEY_HOST=letta_cache
      - LETTA_VALKEY_PORT=6379
      - LETTA_CACHE_BACKEND=valkey
    depends_on:
      - letta_cache
```

Without cache configuration, Letta operates in degraded mode with no caching or background streaming capabilities.