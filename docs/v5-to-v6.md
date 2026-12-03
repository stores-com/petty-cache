# Migrating from v5 to v6

v6 runs the semaphore functions as Lua scripts in Redis, so each one reads and writes a pool in a single atomic call. It also adds `acquireLocks`, `consumeLocks` and `releaseLocks` for taking locks from several semaphores at once. Most code upgrades without changes. Check the three items below.

## Invalid slot indexes are rejected

`releaseLock` and `consumeLock` reject any index that isn't a slot in the pool: a negative, fractional or missing (`undefined`) index, as well as one past the end. The error is the same one v5 used for an index past the end:

```
Index -1 for semaphore key is invalid.
```

v5 silently ignored the other cases. If your code releases or consumes an index it never acquired (for example, `undefined` after a failed `acquireLock`), release only the indexes you hold, or catch the error.

## A semaphore that stays locked rejects with a message

Every semaphore function still waits while another operation holds the pool's `lock:<key>` mutex, checking every 100 ms up to 100 times. If the mutex is still held after that, the function rejects with:

```
Semaphore key is locked.
```

In v5, the same wait ended with an `Error` with an empty message, thrown by `mutex.lock`.

## Redis must allow scripts

The semaphore functions use `EVAL`. v5 already used it to release `mutex.lock` handles, so if v5 worked against your Redis, v6 will too.

## Running v5 and v6 side by side

`retrieveOrCreate` and every v5 semaphore function change a pool while holding its `lock:<key>` mutex. The v6 scripts don't touch a pool while that mutex is held, so apps on v5 and v6 can share the same semaphores while you roll the upgrade out.
