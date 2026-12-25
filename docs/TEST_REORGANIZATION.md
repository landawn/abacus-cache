# Unit-test reorganization

The starting point was the working tree at `c493a3f` on 2026-12-24. All 27 original unit-test files were reviewed. There were no separate review-pass files. Cases appended to unrelated groups moved alongside the methods or behavior they exercise. The sequential and concurrent model checks in `OffHeapCacheRandomizedTest` already had separate owners and stayed in place.

## What changed

| Area | Before | After | Change | Where the cases went |
| --- | ---: | ---: | ---: | --- |
| Base cache, local adapters and cache statistics | 244 | 252 | +8 | Shared entry operations moved to `InMemoryCacheContractTest`. Worker reuse and shutdown moved to `CacheWorkerPoolContractTest` and `CacheLifecycleContractTest`. Local construction adds two invocations. Caffeine listener and late-write races add six. |
| Cache factory | 171 | 250 | +79 | `CacheFactoryTest` separates provider validation, built-in constructors, custom providers, class loading, cleanup, IPv6 literals and cluster seed classification. IPv6 literals account for 40 additional invocations and DNS/IPv4 tokens for nine. Other cases separate quoted options, malformed hosts, zones, seeds, prefixes and provider forms. |
| Distributed cache and client defaults | 140 | 143 | +3 | `DistributedCacheClientCompatibilityTest` owns the legacy method pairs, proxies and recursion guards. Array, collection, character-index and exception-graph assertions now have focused cases in `AbstractDistributedCacheClientTest`. Breaker admission, probe recovery and interrupt evidence remain separate. |
| Redis and Kryo | 314 | 381 | +67 | `JedisClientConstructionContractTest` shares constructor checks. Standalone sharding stays in `JRedisTest` and slot migration in `JRedisClusterTest`. Address, pool, conditional write and disconnect cases add 43 invocations. Constructor boundaries add two. Kryo length, flags, timestamp, size and foreign payload cases add 22. |
| Off-heap caches and fallback diagnostics | 527 | 564 | +37 | Thirteen backend loops now report both backends separately. Negative fields and invalid timing triples in `OffHeapCacheStatsTest` add 24 invocations. `KryoFallbackTest` owns warning and appender failures. |
| Memcached client and lock | 548 | 576 | +28 | Constructor, counter, transcoder and key matrices add 26 invocations. Two independent timeout and cancellation checks were split, and one new test forces a second reader to cancel while the first is inside the delegate. |
| **Total** | **1,944** | **2,166** | **+222** | **52 unit-test classes, up from 27** |

JUnit reports an invocation for each parameter row. The number of annotated test methods fell from 1,307 to 1,297, including an increase from 233 to 305 parameterized methods. The reorganization retained all original scenarios. A shared assertion body can now serve several independent inputs or backend implementations.

### Off-heap tests

`AbstractOffHeapCacheTest` retains constructor validation, shutdown registration, segment reclamation and native-copy rollback. The following classes separate the other behavior groups.

| Behavior | Classes |
| --- | --- |
| Both native backends | `OffHeapCacheContractTest`, `OffHeapAllocatorTest`, `OffHeapCacheRandomizedTest` |
| Backend-specific construction and memory | `OffHeapCacheTest`, `ForeignMemoryOffHeapCacheTest` |
| Startup, serialization and buffers | `OffHeapCacheInitializationTest`, `OffHeapCacheSerializationTest`, `OffHeapCacheJsonFallbackTest`, `OffHeapCacheBufferTest` |
| Disk operations, rollback and promotion | `OffHeapCacheDiskReadTest`, `OffHeapCacheDiskWriteTest`, `OffHeapCacheDiskWriteFailureTest`, `OffHeapCachePromotionTest`, `OffHeapCacheStoreCleanupTest` |
| Expiration, replacement and eviction | `OffHeapCacheExpirationTest`, `OffHeapCacheReplacementTest`, `OffHeapCacheEvictionTest` |
| Concurrent access | `OffHeapCacheConcurrentReadTest`, `OffHeapCacheConcurrentEvictionTest` |
| Shutdown and diagnostics | `OffHeapCacheCloseTest`, `OffHeapCacheCloseFailureTest`, `OffHeapCacheCleanupWarningTest` |
| Accounting and statistics | `OffHeapCacheAccountingTest`, `OffHeapCacheStatsTest` |

Five pairs of Unsafe and foreign-memory tests now use `OffHeapBackend` in `OffHeapCacheContractTest`. They cover the three convenience constructors, rejection of a zero maximum block size without closing the supplied store, and reading back a region filled through its last slot. The concurrency case with a shared timeout still has one budget for both backends.

### Other shared behavior

- `CacheStatsTest` supplies separate rate expectations for ordinary, zero and overflowing request counts. `LocalCacheTest` keeps positive, zero and negative expiration settings as separate rows.
- `DistributedCacheClientCompatibilityTest` uses the same assertions for missing implementations and a recursively delegating proxy. Both directions of both method pairs still check the exception messages.
- `KryoPayloadContractTest` checks the original counter and text samples through Redis single and bulk reads and through the Memcached transcoder. The two Redis-only counters stay on that path. Class registration changes still run in isolated loaders.
- `SpyMemcachedFutureTest` retains synchronous waits and failure cleanup. `SpyMemcachedOperationFutureContractTest` covers operation futures and `SpyMemcachedFlushFutureTest` covers flush behavior. The simultaneous timeout race remains alongside the controlled ordering test, which checks each reader's exception cause and a single cancellation.

## Verification and remaining gaps

The before and after runs used separate, initially empty build directories with copies of the source tree and the original POM. Both ran `mvn -o -B test jacoco:report` on JDK 25 with release 25. No previous JaCoCo execution data was included. Both runs had zero failures, errors or skipped tests.

The `AbacusCacheTestSuite` launcher also passed all 2,166 invocations with class and method order randomized using seed `20261224`. Its Surefire reports matched normal discovery by class, case name and multiplicity. This run used a separate JaCoCo data file. The launcher, POM, tags, log capture locks, timeout and opt-in test profiles are unchanged.

| JaCoCo 0.8.16 metric | Before | After |
| --- | ---: | ---: |
| Instructions | 23,221 / 23,336 (99.51%) | 23,221 / 23,336 (99.51%) |
| Lines | 5,089 / 5,124 (99.32%) | 5,089 / 5,124 (99.32%) |
| Branches | 3,254 / 3,339 (97.45%) | 3,254 / 3,339 (97.45%) |
| Methods | 936 / 936 | 936 / 936 |
| Classes | 82 / 82 | 82 / 82 |

The covered instruction and branch counts matched on every production source line in these two reports. Scheduling can affect which concurrent paths run on a given invocation. The 35 uncovered lines and 85 missed branch outcomes include allocation and cleanup failures, contention retries, cancellation outcomes and fallback diagnostics.

The existing array allocation test remains active. The separate collection allocation example in `AbstractJedisCacheClientTest` was already commented out and remains outside discovery. The optional live integration and performance profiles were excluded from the comparison. See [Testing](TESTING.md) for the normal discovery rules, launcher and opt-in profiles.
