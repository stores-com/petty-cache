# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [6.0.0] - 2026-12-02
See the [v5 to v6 migration guide](docs/v5-to-v6.md).
### Added
- `pettyCache.semaphore.acquireLocks(keys, [options])` acquires a lock from each of several semaphores in one atomic Redis step, or from none of them. A caller never holds some pools' locks while it waits for another, so two callers can't each hold a lock the other needs. It retries the whole set with the same options as `acquireLock`, and resolves with the indexes in the order of `keys`.
- `pettyCache.semaphore.consumeLocks(keys, indexes)` and `pettyCache.semaphore.releaseLocks(keys, indexes)` consume or release the locks `acquireLocks` resolved with. Each key is handled on its own, so one that fails doesn't stop the others, and they reject with the first failure in the order of `keys`.
### Changed
- `acquireLock`, `consumeLock`, `expand`, `releaseLock` and `reset` each run as one Lua script in Redis, instead of reading and writing the pool from Node under its `lock:<key>` mutex. Each is a single atomic Redis call, and none of them takes or waits for that mutex anymore, so apps on v5 and v6 can't share semaphores: upgrade them together.
- Every semaphore function except `retrieveOrCreate` needs Redis to run scripts. The scripts call only `GET`, `SET` and `DEL`, but the Redis user needs the `@scripting` ACL category for `EVAL`. On a clustered Redis, every key passed to one `acquireLocks` call has to share a single hash tag.
- `retrieveOrCreate` reads an existing pool without taking its mutex, and takes the mutex only to create a pool, so callers no longer wait for each other on every call. It creates the pool with `SET NX`, so a size function that outlasts the mutex's TTL can't overwrite a pool another caller created.
- `expand` rejects a size that isn't a whole number, after converting it to a number as v5 did, or that is over 100,000. It grows the pool inside Redis, so the cap stops a runaway size such as `expand(key, Infinity)` from holding up Redis. Every script decodes the whole pool on each call, roughly 0.2 ms per 1,000 slots.
- `acquireLock` and `acquireLocks` reject an invalid `ttl`, such as `undefined`, `NaN`, `Infinity` or a string.
- The scripts report errors as Redis error replies, so errors such as `Semaphore <key> doesn't exist.` reach you as node-redis `SimpleError`s, a subclass of `Error`, with the same messages. Redis counts them in `INFO errorstats` under the message's first word, such as `errorstat_Semaphore`.
- `releaseLock` and `consumeLock` reject an index that isn't a slot in the pool, including a negative, fractional or missing index. v5 ignored those.
- Redis scripts live in the `lua` folder, including the one that releases a `mutex.lock` handle. The package reads that folder when it loads, so a bundler has to ship the folder with the code.

## [5.1.1] - 2026-10-26
### Fixed
- Disposing a `pettyCache.mutex.lock()` handle no longer rejects when Redis fails. The error is ignored and the lock expires via its TTL, as with the semaphore functions. Before, an `await using` block threw after its work succeeded, or wrapped its own error in a `SuppressedError`.

## [5.1.0] - 2026-10-26
### Added
- `pettyCache.mutex.lock()` resolves with a lock handle. Declare it with `await using` to release the lock when the block exits, even when it throws. The handle only releases its own lock: if the TTL expired and another caller acquired the lock, disposing the handle leaves the newer lock in place.
### Changed
- Mutex locks store a random value in Redis instead of `'1'`. `pettyCache.mutex.unlock()` still releases a lock whoever holds it.

## [5.0.0] - 2026-10-15
See the [v4 to v5 migration guide](docs/v4-to-v5.md).
### Added
- `pettyCache.close()` stops the background refresh intervals started by `fetchAndRefresh` and gracefully closes the Redis client connection.
### Changed
- Callback support is removed. Every function returns a promise.
- Cache-miss functions and `retrieveOrCreate`'s `size` option must be async (or plain-return) functions; callback-style functions are no longer supported.
- Upgraded the `redis` client from v3 to v6. The client is connected automatically, and injected clients must be node-redis v6 clients.
- The constructor takes a node-redis v6 options object, passed to `redis.createClient()` untouched. The `(port, [host, [options]])` signature and node-redis v3 option names (`auth_pass`, `host`, `port`, `enable_offline_queue`, and friends) are no longer supported.
## [4.0.1] - 2026-08-05
### Fixed
- A callback that throws is no longer invoked a second time with its own error. Callbacks are now invoked on the next tick, outside of the promise chain, so a throw from within a callback surfaces as an uncaught exception instead of being swallowed. Affects every callback-style function.

## [4.0.0] - 2026-08-03
### Changed
- Every function now supports both callbacks and promises (async/await) — omit the callback to receive a promise. This includes cache-miss functions and `retrieveOrCreate`'s `size` option, which may now be async functions.
- Callback support is deprecated and will be removed in v5. Callback-style usage now emits a once-per-process `DeprecationWarning` per function.
- Removed the `async` dependency.
### Fixed
- A cache-miss function that throws synchronously no longer leaves the in-process locks for its key held forever.
- Background refresh failures in `fetchAndRefresh` no longer produce unhandled promise rejections.

## [3.7.0] - 2026-03-12
### Changed
- Added the ability for `pettyCache.bulkGet`, `pettyCache.bulkSet`, and `pettyCache.bulkFetch` functions to support callbacks and promises.

## [3.6.0] - 2026-02-12
### Changed
- Added the ability for `pettyCache.get`, `pettyCache.set`, and `pettyCache.patch` functions to support callbacks and promises.

## [3.5.0] - 2025-05-01
### Changed
- Added the ability for `pettyCache.del` functions to support callbacks and promises.

## [3.4.0] - 2025-02-21
### Changed
- Added the ability for `pettyCache.mutex` functions to support callbacks and promises.

## [3.3.0] - 2024-07-03
### Changed
- Added the ability for `pettyCache.fetch` to support async functions.

## [3.2.0] - 2021-04-05
### Changed
- Upgraded `redis` version to `~3.1.0`.

## [3.1.0] - 2021-02-16
### Added
- Added the ability for `pettyCache.bulkFetch` to specify TTL options.