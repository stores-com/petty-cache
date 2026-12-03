# Migrating from v5 to v6

v6 runs the semaphore functions that change a pool as Lua scripts in Redis, so each change is a single atomic call. It also adds `acquireLocks`, `consumeLocks` and `releaseLocks` for working with several semaphores at once. Most code upgrades without changes. Check the items below.

## Upgrade every app that shares semaphores at once

v5 changes a pool by reading it, changing it in your app and writing it back while it holds the pool's `lock:<key>` mutex. v6 changes a pool in one script and doesn't use that mutex, so while v5 and v6 apps share a semaphore, a v5 write can undo a v6 change. Upgrade every app that uses the same semaphores together, or stop the v5 apps first.

## Redis must run the scripts

Every semaphore function except `retrieveOrCreate` changes a pool with a Lua script run by `EVAL`. `retrieveOrCreate` uses `EVAL` only to release the mutex it takes to create a pool. The scripts call only `GET`, `SET` and `DEL`, the commands v5 used, so check that:

- The Redis user may run `EVAL` (the `@scripting` ACL category), and any proxy between your app and Redis passes it through.
- On a clustered Redis, every key passed to one `acquireLocks` call has to hash to the same slot. Give semaphores you acquire together a shared hash tag, such as `{semaphores}:offer-1` and `{semaphores}:offer-2`.

## expand grows a pool to at most 100,000 slots

`expand` converts its size to a number, as v5 did, and rejects a size that isn't a whole number or is over 100,000:

```
Size Infinity for semaphore key is invalid.
```

Sizes v5 accepted still work, up to 100,000. v5 had no upper limit, and threw a `RangeError` for most sizes that weren't whole numbers. `expand` grows the pool inside Redis, so without the cap `expand(key, Infinity)` would hold up Redis indefinitely. `retrieveOrCreate` builds a pool in your app and handles its size as v5 did.

Every script decodes and re-encodes the whole pool inside Redis, roughly 0.2 ms per 1,000 slots per call (more when most slots are held), and other clients wait while it runs. Near 100,000 slots, each call takes tens of milliseconds.

## A ttl must be a finite number

`acquireLock` and `acquireLocks` reject a `ttl` option that isn't a finite number, including an explicit `undefined`:

```
TTL undefined is invalid.
```

v5 stored such a slot so that it either expired at once (for `undefined`, `NaN`, `Infinity`, `null`, booleans, an empty string or an empty array) or never expired (for other strings and objects). v6 doesn't read those stored ttls: an acquire that has to check one fails with a Lua error.

## Invalid slot indexes are rejected

`releaseLock` and `consumeLock` reject any index that isn't a slot in the pool: a negative, fractional or missing (`undefined`) index, as well as one past the end. The error is the same one v5 used for an index past the end:

```
Index -1 for semaphore key is invalid.
```

v5 silently ignored the other cases. If your code releases or consumes an index it never acquired (for example, `undefined` after a failed `acquireLock`), release only the indexes you hold, or catch the error.

## Semaphore errors come from Redis

The scripts report errors as Redis error replies, so errors such as `Semaphore key doesn't exist.` reach you as node-redis's `SimpleError`, a subclass of `Error`, instead of a plain `Error`. The messages are the same. Redis counts these errors in `INFO errorstats` under the message's first word, such as `errorstat_Semaphore`, so a busy pool that runs out of slots shows up there.
