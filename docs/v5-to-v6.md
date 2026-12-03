# Migrating from v5 to v6

v6 runs the semaphore functions that change a pool as Lua scripts in Redis, so each change is a single atomic call. It also adds `acquireLocks`, `consumeLocks` and `releaseLocks` for working with several semaphores at once. Most code upgrades without changes. Check the items below.

## Redis must run the scripts

Every semaphore function except `retrieveOrCreate` runs a Lua script with `EVAL`. In v5 they used only `GET`, `SET` and `DEL`, so check that:

- The Redis user may run scripts (the `@scripting` ACL category), and any proxy between your app and Redis passes `EVAL` through.
- On a clustered Redis, each script's keys hash to the same slot. A script touches a semaphore's key and its `lock:<key>` mutex key, so give semaphore keys a hash tag: `{offer-1}:semaphore` and `lock:{offer-1}:semaphore` share a slot. Every key passed to one `acquireLocks` call has to share a single hash tag.

## Pool sizes must be whole numbers up to 100,000

`retrieveOrCreate` and `expand` reject a size that isn't a whole number, or that is over 100,000:

```
Size Infinity for semaphore key is invalid.
```

v5 threw a `RangeError` for a size that wasn't a whole number, and had no upper limit. In v6, every script decodes and re-encodes the whole pool inside Redis, so its cost grows with the pool's size, and a larger pool would hold up every other Redis client on each call.

## A ttl must be a number

`acquireLock` and `acquireLocks` reject a `ttl` option that isn't a finite number, including an explicit `undefined`:

```
TTL undefined is invalid.
```

v5 stored such a slot with a `null` ttl, which counts as expired at once, or, for a string, with the string appended to the time, which never expires. v6 still reads slots like these the way v5 did.

## Invalid slot indexes are rejected

`releaseLock` and `consumeLock` reject any index that isn't a slot in the pool: a negative, fractional or missing (`undefined`) index, as well as one past the end. The error is the same one v5 used for an index past the end:

```
Index -1 for semaphore key is invalid.
```

v5 silently ignored the other cases. If your code releases or consumes an index it never acquired (for example, `undefined` after a failed `acquireLock`), release only the indexes you hold, or catch the error.

## A semaphore that stays locked rejects with a message

`acquireLock`, `acquireLocks`, `consumeLock`, `consumeLocks`, `expand`, `releaseLock`, `releaseLocks` and `reset` still wait while another operation holds the pool's `lock:<key>` mutex, checking every 100 ms up to 100 times. If the mutex is still held after that, they reject with:

```
Semaphore key is locked.
```

In v5, the same wait ended with an `Error` with an empty message, thrown by `mutex.lock`. `retrieveOrCreate` still takes the mutex with `mutex.lock` when it creates a pool, so it still rejects that way.

## Running v5 and v6 side by side

Every v5 semaphore function changes a pool while holding its `lock:<key>` mutex. The v6 scripts don't touch a pool while that mutex is held, so apps on v5 and v6 can share the same semaphores while you roll the upgrade out. Two things to know:

- This relies on each v5 operation finishing within the mutex's 1 second TTL, as it always has between two v5 apps.
- On a busy pool, v6 apps get fewer slots than v5 apps until the rollout finishes, because a v6 script only runs at a moment when no v5 app holds the mutex. Roll the upgrade out quickly.
