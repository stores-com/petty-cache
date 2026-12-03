# Migrating from v5 to v6

v6 runs the semaphore functions that change a pool as Lua scripts in Redis, so each change is a single atomic call. It also adds `acquireLocks`, `consumeLocks` and `releaseLocks` for working with several semaphores at once. Most code upgrades without changes. Check the items below.

## Redis must run the scripts

Every semaphore function except `retrieveOrCreate` changes a pool with a Lua script run by `EVAL`. `retrieveOrCreate` uses `EVAL` only to release the mutex it takes to create a pool. The scripts call only `GET`, `SET` and `DEL`, the commands v5 used, so check that:

- The Redis user may run `EVAL` (the `@scripting` ACL category), and any proxy between your app and Redis passes it through.
- On a clustered Redis, each script's keys hash to the same slot. A script touches a semaphore's key and its `lock:<key>` mutex key, so give semaphore keys a hash tag: `{offer-1}:semaphore` and `lock:{offer-1}:semaphore` share a slot. Every key passed to one `acquireLocks` call has to share a single hash tag, which puts those semaphores in one slot.

## Pool sizes are capped at 100,000

`retrieveOrCreate` and `expand` convert a size to a number, as v5 did, and `retrieveOrCreate` still raises a size below 1 to 1. They then reject a size that isn't a whole number or is over 100,000:

```
Size Infinity for semaphore key is invalid.
```

Sizes v5 accepted still work, up to 100,000. v5 had no upper limit, and threw a `RangeError` for most sizes that weren't whole numbers.

In v6, every script decodes and re-encodes the whole pool inside Redis, roughly 0.2 ms per 1,000 slots per call (more when most slots are held), and other clients wait while it runs. The cap stops a runaway size, such as `expand(key, Infinity)`, from holding up Redis indefinitely. It doesn't make a large pool cheap: near the cap, each call takes tens of milliseconds.

## A ttl must be a finite number

`acquireLock` and `acquireLocks` reject a `ttl` option that isn't a finite number, including an explicit `undefined`:

```
TTL undefined is invalid.
```

v5 stored such a slot so that it either expired at once (for `undefined`, `NaN`, `Infinity`, `null`, booleans, an empty string or an empty array) or never expired (for other strings and objects). v6 reads slots stored that way the same as v5 did.

## Invalid slot indexes are rejected

`releaseLock` and `consumeLock` reject any index that isn't a slot in the pool: a negative, fractional or missing (`undefined`) index, as well as one past the end. The error is the same one v5 used for an index past the end:

```
Index -1 for semaphore key is invalid.
```

v5 silently ignored the other cases. If your code releases or consumes an index it never acquired (for example, `undefined` after a failed `acquireLock`), release only the indexes you hold, or catch the error.

## A semaphore that stays locked rejects with a message

`acquireLock`, `acquireLocks`, `consumeLock`, `consumeLocks`, `expand`, `releaseLock`, `releaseLocks` and `reset` still wait while another operation holds the pool's `lock:<key>` mutex, checking every 100 ms up to 100 times (`acquireLock` and `acquireLocks` start over on each retry). If the mutex is still held after that, they reject with:

```
Semaphore key is locked.
```

In v5, the same wait ended with an `Error` with an empty message, thrown by `mutex.lock`. `retrieveOrCreate` still takes the mutex with `mutex.lock` when it creates a pool, so it still rejects that way.

## Running v5 and v6 side by side

Every v5 semaphore function changes a pool while holding its `lock:<key>` mutex. The v6 scripts don't touch a pool while that mutex is held, so apps on v5 and v6 can share the same semaphores while you roll the upgrade out. Two things to know:

- This relies on each v5 operation finishing within the mutex's 1 second TTL, as it always has between two v5 apps.
- A v5 operation makes v6 calls on that pool wait, but v6 calls never make v5 wait, so how a busy pool's slots split between v5 and v6 apps depends on how often each calls. Roll the upgrade out quickly.
