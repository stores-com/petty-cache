const crypto = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');
const timers = require('node:timers/promises');

const lock = require('lock').Lock();
const memoryCache = require('memory-cache');
const redis = require('redis');

// The Redis scripts in the lua folder, keyed by file name without the extension
const scripts = Object.fromEntries(fs.readdirSync(path.join(__dirname, 'lua')).filter(file => file.endsWith('.lua')).map(file => [path.basename(file, '.lua'), fs.readFileSync(path.join(__dirname, 'lua', file), 'utf8')]));

/**
 * Acquires the in-process lock for the given key and resolves once it's held.
 * @param {string} key
 * @returns {Promise<Function>} Resolves with a function that releases the lock.
 */
function acquireLock(key) {
    return new Promise(resolve => {
        lock(key, release => resolve(release()));
    });
}

/**
 * Returns a random integer between min and max, inclusive.
 * @param {number} min
 * @param {number} max
 * @returns {number}
 */
function random(min, max) {
    if (min === max) {
        return min;
    }

    return Math.floor(Math.random() * (max - min + 1) + min);
}

/**
 * Creates a new PettyCache instance backed by Redis.
 * @param {RedisClient|Object} [options] - A node-redis v6 client, or options for redis.createClient().
 */
function PettyCache(options) {
    const intervals = {};
    let redisClient;

    if (options instanceof redis.RedisClient) {
        redisClient = options;
    } else {
        redisClient = redis.createClient(options);
    }

    //eslint-disable-next-line no-console
    redisClient.on('error', err => console.warn(`Warning: Redis reported a client error: ${err}`));

    // Connect automatically; commands issued while the client is connecting are queued.
    // Connection errors surface through the error event above and as rejected commands.
    if (!redisClient.isOpen) {
        redisClient.connect().catch(() => {});
    }

    /**
     * Fetches multiple keys from Redis.
     * @param {string[]} keys
     * @returns {Promise<Object>} Resolves with an object mapping each key to {exists, value}.
     */
    async function bulkGetFromRedis(keys) {
        // Try to get values from Redis
        const data = await redisClient.mGet(keys);

        const values = {};

        for (let i = 0; i < keys.length; i++) {
            const key = keys[i];
            const value = data[i];

            if (value === null) {
                values[key] = { exists: false };
                continue;
            }

            values[key] = { exists: true, value: PettyCache.parse(value) };
        }

        return values;
    }

    /**
     * Fetches a single key from the in-process memory cache.
     * @param {string} key
     * @returns {{exists: boolean, value: *}}
     */
    function getFromMemoryCache(key) {
        // Try to get value from memory cache
        const value = memoryCache.get(key);

        // Return value from the memory cache if it's not null
        if (value !== null) {
            return { exists: true, value };
        }

        // If the key exists, the value in the memory cache is null
        if (memoryCache.keys().includes(key)) {
            return { exists: true, value: null };
        }

        // The key wasn't found in memory cache
        return { exists: false };
    }

    /**
     * Fetches a single key from Redis.
     * @param {string} key
     * @returns {Promise<{exists: boolean, value: *}>}
     */
    async function getFromRedis(key) {
        // Try to get value from Redis
        const data = await redisClient.get(key);

        // Return if the key wasn't found in Redis
        if (data === null) {
            return { exists: false };
        }

        return { exists: true, value: PettyCache.parse(data) };
    }

    /**
     * Resolves TTL options into a {min, max} object in milliseconds. Defaults to 30–60 seconds.
     * @param {Object} options
     * @param {number|Object} [options.ttl] - Fixed ms value, or an object with min/max properties.
     * @returns {{min: number, max: number}}
     */
    function getTtl(options) {
        // Default TTL is 30-60 seconds
        const ttl = {
            max: 60000,
            min: 30000
        };

        if (Object.hasOwn(options, 'ttl')) {
            if (typeof options.ttl === 'number') {
                ttl.max = options.ttl;
                ttl.min = options.ttl;
            } else {
                if (Object.hasOwn(options.ttl, 'max')) {
                    ttl.max = options.ttl.max;
                }

                if (Object.hasOwn(options.ttl, 'min')) {
                    ttl.min = options.ttl.min;
                }
            }
        }

        return ttl;
    }

    /**
     * Returns data from cache for each key if available; otherwise executes func for the missing keys
     * and stores the results in cache before returning.
     * @param {Array} keys - An array of cache keys.
     * @param {Function} func - Called with the missing keys: async func(keys).
     * @param {Object} [options] - Optional settings.
     * @param {number|Object} [options.ttl] - TTL in ms, or object with min/max properties.
     * @returns {Promise<Object>} Resolves with an object mapping each key to its cached value.
     */
    this.bulkFetch = async (keys, func, options = {}) => {
        // If there aren't any keys, return
        if (!keys.length) {
            return {};
        }

        const _keys = Array.from(new Set(keys));
        const values = {};

        // Try to get values from memory cache
        for (let i = _keys.length - 1; i >= 0; i--) {
            const key = _keys[i];
            const result = getFromMemoryCache(key);

            if (result.exists) {
                values[key] = result.value;
                _keys.splice(i, 1);
            }
        }

        // If there aren't any keys left, return
        if (!_keys.length) {
            return values;
        }

        // Try to get values from Redis
        const results = await bulkGetFromRedis(_keys);

        for (let i = _keys.length - 1; i >= 0; i--) {
            const key = _keys[i];
            const result = results[key];

            if (result.exists) {
                _keys.splice(i, 1);
                values[key] = result.value;

                // Store value in memory cache with a short expiration
                memoryCache.put(key, result.value, random(2000, 5000));
            }
        }

        // If there aren't any keys left, return
        if (!_keys.length) {
            return values;
        }

        // Execute the specified function for remaining keys
        const data = await func(_keys);

        Object.keys(data).forEach(key => values[key] = data[key]);

        await this.bulkSet(data, options);

        return values;
    };

    /**
     * Gets cached values for an array of keys.
     * @param {Array} keys - An array of cache keys.
     * @returns {Promise<Object>} Resolves with an object mapping each key to its value, or null if not found.
     */
    this.bulkGet = async (keys) => {
        // If there aren't any keys, return
        if (!keys.length) {
            return {};
        }

        const _keys = Array.from(new Set(keys));
        const values = {};

        // Try to get values from memory cache
        for (let i = _keys.length - 1; i >= 0; i--) {
            const key = _keys[i];
            const result = getFromMemoryCache(key);

            if (result.exists) {
                values[key] = result.value;
                _keys.splice(i, 1);
            }
        }

        // If there aren't any keys left, return
        if (!_keys.length) {
            return values;
        }

        // Try to get values from Redis
        const results = await bulkGetFromRedis(_keys);

        for (let i = 0; i < _keys.length; i++) {
            const key = _keys[i];
            const result = results[key];

            if (!result.exists) {
                values[key] = null;
                continue;
            }

            values[key] = result.value;

            // Store value in memory cache with a short expiration
            memoryCache.put(key, result.value, random(2000, 5000));
        }

        return values;
    };

    /**
     * Sets multiple key/value pairs in cache simultaneously.
     * @param {Object} values - An object mapping cache keys to their values.
     * @param {Object} [options] - Optional settings.
     * @param {number|Object} [options.ttl] - TTL in ms, or object with min/max properties.
     * @returns {Promise}
     */
    this.bulkSet = async (values, options = {}) => {
        // Get TTL based on specified options
        const ttl = getTtl(options);

        // Redis does not have an MSETEX command; individual PSETEX commands issued in the
        // same tick are automatically pipelined into a single round trip by node-redis
        await Promise.all(Object.keys(values).map(key => {
            const value = values[key];

            // Store value in memory cache with a short expiration
            memoryCache.put(key, value, random(2000, 5000));

            return redisClient.pSetEx(key, random(ttl.min, ttl.max), PettyCache.stringify(value));
        }));
    };

    /**
     * Stops the background refresh intervals started by fetchAndRefresh and gracefully
     * closes the Redis client connection.
     * @returns {Promise}
     */
    this.close = async () => {
        Object.keys(intervals).forEach(key => {
            clearInterval(intervals[key]);
            delete intervals[key];
        });

        if (redisClient.isOpen) {
            await redisClient.close();
        }
    };

    /**
     * Deletes a key from both the memory cache and Redis.
     * @param {string} key - The cache key to delete.
     * @returns {Promise}
     */
    this.del = async (key) => {
        await redisClient.del(key);
        memoryCache.del(key);
    };

    /**
     * Returns data from cache if available; otherwise executes func, stores the result, and returns it.
     * Uses double-checked locking to prevent cache stampedes.
     * @param {string} key - The cache key.
     * @param {Function} func - Called on cache miss: async func().
     * @param {Object} [options] - Optional settings.
     * @param {number|Object} [options.ttl] - TTL in ms, or object with min/max properties.
     * @returns {Promise<*>} Resolves with the cached or newly fetched value.
     */
    this.fetch = async (key, func, options = {}) => {
        // Try to get value from memory cache
        let result = getFromMemoryCache(key);

        // Return value from memory cache if it exists
        if (result.exists) {
            return result.value;
        }

        // Double-checked locking: http://en.wikipedia.org/wiki/Double-checked_locking
        const releaseMemoryCacheLock = await acquireLock(`fetch-memory-cache-lock-${key}`);

        try {
            // Try to get value from memory cache
            result = getFromMemoryCache(key);

            // Return value from memory cache if it exists
            if (result.exists) {
                return result.value;
            }

            // Try to get value from Redis
            result = await getFromRedis(key);

            // Return value from Redis if it exists
            if (result.exists) {
                memoryCache.put(key, result.value, random(2000, 5000));
                return result.value;
            }

            // Double-checked locking: http://en.wikipedia.org/wiki/Double-checked_locking
            const releaseRedisLock = await acquireLock(`fetch-redis-lock-${key}`);

            try {
                // Try to get value from memory cache
                result = getFromMemoryCache(key);

                // Return value from memory cache if it exists
                if (result.exists) {
                    return result.value;
                }

                // Try to get value from Redis
                result = await getFromRedis(key);

                // Return value from Redis if it exists
                if (result.exists) {
                    memoryCache.put(key, result.value, random(2000, 5000));
                    return result.value;
                }

                // Execute the specified function and place the results in cache before returning the data
                const data = await func();

                await this.set(key, data, options);

                return data;
            } finally {
                releaseRedisLock();
            }
        } finally {
            releaseMemoryCacheLock();
        }
    };

    /**
     * Like fetch(), but also sets up a background interval to proactively refresh the cached value
     * before it expires, preventing cache misses under sustained load.
     * @param {string} key - The cache key.
     * @param {Function} func - Called on cache miss and on each refresh interval: async func().
     * @param {Object} [options] - Optional settings.
     * @param {number|Object} [options.ttl] - TTL in ms, or object with min/max properties.
     * @returns {Promise<*>} Resolves with the cached or newly fetched value.
     */
    this.fetchAndRefresh = async (key, func, options = {}) => {
        // Get TTL based on specified options
        const ttl = getTtl(options);

        if (!intervals[key]) {
            const delay = ttl.min / 2;

            intervals[key] = setInterval(async () => {
                // This distributed lock prevents multiple clients from executing func at the same time
                try {
                    await this.mutex.lock(`interval-${key}`, { ttl: delay - 100 });
                } catch (err) {
                    return;
                }

                // Execute the specified function and update cache, trying again next interval on failure
                try {
                    const data = await func();

                    await this.set(key, data, options);
                } catch (err) {
                    return;
                }
            }, delay);
        }

        return this.fetch(key, func, options);
    };

    /**
     * Gets a cached value.
     * @param {string} key - The cache key.
     * @returns {Promise<*>} Resolves with the cached value, or null if not found.
     */
    this.get = async (key) => {
        // Try to get value from memory cache
        let result = getFromMemoryCache(key);

        // Return value from memory cache if it exists
        if (result.exists) {
            return result.value;
        }

        // Double-checked locking: http://en.wikipedia.org/wiki/Double-checked_locking
        const releaseMemoryCacheLock = await acquireLock(`get-memory-cache-lock-${key}`);

        try {
            // Try to get value from memory cache
            result = getFromMemoryCache(key);

            // Return value from memory cache if it exists
            if (result.exists) {
                return result.value;
            }

            // Try to get value from Redis
            result = await getFromRedis(key);

            // Return null if the key wasn't found in Redis
            if (!result.exists) {
                return null;
            }

            // Store value in memory cache with a short expiration
            memoryCache.put(key, result.value, random(2000, 5000));

            return result.value;
        } finally {
            releaseMemoryCacheLock();
        }
    };

    this.mutex = {
        /**
         * Acquires a distributed mutex lock in Redis.
         * @param {string} key - The lock key.
         * @param {Object} [options] - Optional settings.
         * @param {number} [options.ttl=1000] - Lock TTL in ms.
         * @param {Object} [options.retry] - Retry options.
         * @param {number} [options.retry.times=1] - Number of acquisition attempts.
         * @param {number} [options.retry.interval=100] - Delay between retries in ms.
         * @returns {Promise<AsyncDisposable>} Resolves with a lock handle; disposing it (`await using`) releases the lock if this caller still holds it.
         */
        lock: async (key, options = {}) => {
            options.retry = Object.hasOwn(options, 'retry') ? options.retry : {};
            options.retry.interval = Object.hasOwn(options.retry, 'interval') ? options.retry.interval : 100;
            options.retry.times = Object.hasOwn(options.retry, 'times') ? options.retry.times : 1;
            options.ttl = Object.hasOwn(options, 'ttl') ? options.ttl : 1000;

            // Identifies this holder so its handle only releases its own lock
            const value = crypto.randomUUID();

            const attempt = async () => {
                const res = await redisClient.set(key, value, { NX: true, PX: options.ttl });

                if (!res) {
                    throw new Error();
                }

                if (res !== 'OK') {
                    throw new Error(res);
                }

                return {
                    [Symbol.asyncDispose]: async () => {
                        // Release errors are ignored; the mutex lock expires via its TTL
                        await redisClient.eval(scripts.releaseMutex, { arguments: [value], keys: [key] }).catch(() => {});
                    }
                };
            };

            let attempts = options.retry.times;

            while (attempts > 1) {
                try {
                    return await attempt();
                } catch (err) {
                    attempts--;
                    await timers.setTimeout(options.retry.interval);
                }
            }

            return attempt();
        },
        /**
         * Releases a distributed mutex lock in Redis, whoever holds it.
         * @param {string} key - The lock key to release.
         * @returns {Promise}
         */
        unlock: async (key) => {
            await redisClient.del(key);
        }
    };

    /**
     * Updates specific properties of a cached object without replacing the whole value.
     * @param {string} key - The cache key of the object to patch.
     * @param {Object} value - Properties to merge into the cached object.
     * @param {Object} [options] - Optional settings passed to set().
     * @param {number|Object} [options.ttl] - TTL in ms, or object with min/max properties.
     * @returns {Promise}
     */
    this.patch = async (key, value, options = {}) => {
        const data = await this.get(key);

        if (!data) {
            throw new Error(`Key ${key} does not exist`);
        }

        for (let k in value) {
            data[k] = value[k];
        }

        await this.set(key, data, options);
    };

    const semaphoreErrors = {
        invalid: (key, index) => `Index ${index} for semaphore ${key} is invalid.`,
        locked: key => `Semaphore ${key} is locked.`,
        missing: key => `Semaphore ${key} doesn't exist.`,
        shrink: (key, size, requestedSize) => `Cannot shrink pool, size is ${size} and you requested a size of ${requestedSize}.`,
        unavailable: key => `Semaphore ${key} doesn't have any available slots.`
    };

    /**
     * Rejects a pool size that isn't a whole number or is over 100,000.
     * The semaphore scripts decode and re-encode the whole pool inside Redis on every call, roughly 0.2 ms per 1,000 slots,
     * so the cap stops a runaway size from holding up every Redis client.
     * @param {string} key - The semaphore key.
     * @param {number} size - The pool size.
     */
    const checkPoolSize = (key, size) => {
        if (!Number.isInteger(size) || size > 100000) {
            throw new Error(`Size ${size} for semaphore ${key} is invalid.`);
        }
    };

    /**
     * Waits for every promise to settle, then rejects with the first rejection in the order given, if any.
     * @param {Promise[]} promises - The promises to wait for.
     * @returns {Promise}
     */
    const settleAll = async (promises) => {
        const results = await Promise.allSettled(promises);
        const failure = results.find(result => result.status === 'rejected');

        if (failure) {
            throw failure.reason;
        }
    };

    /**
     * Runs a semaphore script from the lua folder on the given semaphores, resolving with its reply after 'ok'.
     * While one of the semaphores' mutexes is held, runs it again every 100 ms, up to 100 times:
     * petty-cache v5 changes pools under that mutex, so apps on v5 and v6 can share semaphores during an upgrade.
     * @param {string} name - The script's file name without the extension.
     * @param {string[]} keys - The semaphore keys.
     * @param {Function} args - Returns the script's arguments; called for each run.
     * @returns {Promise<Array>}
     */
    const runSemaphoreScript = async (name, keys, args) => {
        let result;

        for (let i = 0; i < 100; i++) {
            result = await redisClient.eval(scripts[name], { arguments: args().map(String), keys: keys.concat(keys.map(key => `lock:${key}`)) });

            if (result[0] !== 'locked') {
                break;
            }

            await timers.setTimeout(100);
        }

        if (result[0] !== 'ok') {
            throw new Error(semaphoreErrors[result[0]](...result.slice(1)));
        }

        return result.slice(1);
    };

    this.semaphore = {
        /**
         * Acquires a slot in an existing semaphore pool. Retries if no slot is currently available.
         * @param {string} key - The semaphore key.
         * @param {Object} [options] - Optional settings.
         * @param {number} [options.ttl=1000] - Slot TTL in ms, a finite number; expired slots may be reclaimed.
         * @param {Object} [options.retry] - Retry options.
         * @param {number} [options.retry.times=1] - Number of acquisition attempts.
         * @param {number} [options.retry.interval=100] - Delay between retries in ms.
         * @returns {Promise<number>} Resolves with the acquired slot index.
         */
        acquireLock: async (key, options = {}) => {
            const indexes = await this.semaphore.acquireLocks([key], options);

            return indexes[0];
        },
        /**
         * Acquires a slot in each of several semaphore pools in one step: either every pool gives up a slot or none does.
         * Retries the whole set if any pool has no available slot.
         * @param {string[]} keys - The semaphore keys. A key listed twice acquires two slots in that pool.
         * @param {Object} [options] - Optional settings.
         * @param {number} [options.ttl=1000] - Slot TTL in ms, a finite number; expired slots may be reclaimed.
         * @param {Object} [options.retry] - Retry options.
         * @param {number} [options.retry.times=1] - Number of acquisition attempts.
         * @param {number} [options.retry.interval=100] - Delay between retries in ms.
         * @returns {Promise<number[]>} Resolves with the acquired slot indexes, in the order of `keys`.
         */
        acquireLocks: async (keys, options = {}) => {
            options.retry = Object.hasOwn(options, 'retry') ? options.retry : {};
            options.retry.interval = Object.hasOwn(options.retry, 'interval') ? options.retry.interval : 100;
            options.retry.times = Object.hasOwn(options.retry, 'times') ? options.retry.times : 1;
            options.ttl = Object.hasOwn(options, 'ttl') ? options.ttl : 1000;

            if (!Number.isFinite(options.ttl)) {
                throw new Error(`TTL ${options.ttl} is invalid.`);
            }

            const attempt = () => runSemaphoreScript('acquireLocks', keys, () => [Date.now(), options.ttl]);

            let attempts = options.retry.times;

            while (attempts > 1) {
                try {
                    return await attempt();
                } catch (err) {
                    attempts--;
                    await timers.setTimeout(options.retry.interval);
                }
            }

            return attempt();
        },
        /**
         * Permanently consumes a semaphore slot, marking it consumed rather than available.
         * Ensures at least one slot always remains non-consumed.
         * @param {string} key - The semaphore key.
         * @param {number} index - The slot index to consume.
         * @returns {Promise}
         */
        consumeLock: async (key, index) => {
            await runSemaphoreScript('consumeLock', [key], () => [index]);
        },
        /**
         * Permanently consumes the slots acquired by acquireLocks, as consumeLock does for each.
         * Each key is consumed on its own, so one that fails doesn't stop the others. Once every key is done,
         * rejects with the first failure in the order of `keys`.
         * @param {string[]} keys - The semaphore keys passed to acquireLocks.
         * @param {number[]} indexes - The slot indexes acquireLocks resolved with, in the same order.
         * @returns {Promise}
         */
        consumeLocks: async (keys, indexes) => {
            await settleAll(keys.map((key, i) => this.semaphore.consumeLock(key, indexes[i])));
        },
        /**
         * Increases the size of an existing semaphore pool. Cannot shrink a pool.
         * @param {string} key - The semaphore key.
         * @param {number} size - The desired pool size, converted to a number: a whole number up to 100,000, and at least the current size.
         * @returns {Promise}
         */
        expand: async (key, size) => {
            size = Number(size);

            checkPoolSize(key, size);

            await runSemaphoreScript('expand', [key], () => [size]);
        },
        /**
         * Releases an acquired semaphore slot, marking it available again.
         * @param {string} key - The semaphore key.
         * @param {number} index - The slot index to release.
         * @returns {Promise}
         */
        releaseLock: async (key, index) => {
            await runSemaphoreScript('releaseLock', [key], () => [index]);
        },
        /**
         * Releases the slots acquired by acquireLocks, marking each available again.
         * Each key is released on its own, so one that fails doesn't stop the others. Once every key is done,
         * rejects with the first failure in the order of `keys`.
         * @param {string[]} keys - The semaphore keys passed to acquireLocks.
         * @param {number[]} indexes - The slot indexes acquireLocks resolved with, in the same order.
         * @returns {Promise}
         */
        releaseLocks: async (keys, indexes) => {
            await settleAll(keys.map((key, i) => this.semaphore.releaseLock(key, indexes[i])));
        },
        /**
         * Resets all slots in an existing semaphore pool to available.
         * @param {string} key - The semaphore key.
         * @returns {Promise<Array>} Resolves with the reset pool.
         */
        reset: async (key) => {
            const reply = await runSemaphoreScript('reset', [key], () => []);

            return JSON.parse(reply[0]);
        },
        /**
         * Retrieves an existing semaphore pool, or creates one if it doesn't exist.
         * Reading an existing pool takes no mutex. Creating one does, so callers creating the same pool at once run the size function once,
         * unless it fails or outlasts the mutex's 1 second TTL. Either way, the first pool created is kept.
         * @param {string} key - The semaphore key.
         * @param {Object} [options] - Optional settings.
         * @param {number|Function} [options.size=1] - Pool size, or an async function that resolves the size. It's converted to a number,
         * raised to 1 if lower, and must then be a whole number up to 100,000.
         * @returns {Promise<Array>} Resolves with the semaphore pool.
         */
        retrieveOrCreate: async (key, options = {}) => {
            const data = await redisClient.get(key);

            if (data) {
                return JSON.parse(data);
            }

            const lock = await this.mutex.lock(`lock:${key}`, { retry: { times: 100 } });

            try {
                // Another caller may have created the pool while this one waited for the mutex
                const created = await redisClient.get(key);

                if (created) {
                    return JSON.parse(created);
                }

                let size;

                if (typeof options.size === 'function') {
                    size = await options.size();
                } else {
                    size = Object.hasOwn(options, 'size') ? options.size : 1;
                }

                size = Math.max(size, 1);

                checkPoolSize(key, size);

                const pool = Array(size).fill({ status: 'available' });

                // NX keeps a pool another caller created if the size function outlasted this caller's mutex
                if (await redisClient.set(key, JSON.stringify(pool), { NX: true })) {
                    return pool;
                }

                return JSON.parse(await redisClient.get(key));
            } finally {
                await lock[Symbol.asyncDispose]();
            }
        }
    };

    /**
     * Stores a value in both the memory cache and Redis.
     * @param {string} key - The cache key.
     * @param {*} value - The value to cache.
     * @param {Object} [options] - Optional settings.
     * @param {number|Object} [options.ttl] - TTL in ms, or object with min/max properties.
     * @returns {Promise}
     */
    this.set = async (key, value, options = {}) => {
        // Get TTL based on specified options
        const ttl = getTtl(options);

        // Store value in memory cache with a short expiration
        memoryCache.put(key, value, random(2000, 5000));

        // Store value in Redis
        await redisClient.pSetEx(key, random(ttl.min, ttl.max), PettyCache.stringify(value));
    };
}

/**
 * Parses a JSON string produced by PettyCache.stringify(), restoring NaN, null, and undefined.
 * @param {string} text
 * @returns {*}
 */
PettyCache.parse = (text) => {
    return JSON.parse(text, (k, v) => {
        if (v === '__NaN') {
            return NaN;
        } else if (v === '__null') {
            return null;
        } else if (v === '__undefined') {
            return undefined;
        }

        return v;
    });
};

/**
 * Serializes a value to JSON, encoding NaN, null, and undefined as sentinel strings
 * so they survive a Redis round-trip and can be restored by PettyCache.parse().
 * @param {*} value
 * @returns {string}
 */
PettyCache.stringify = (value) => {
    return JSON.stringify(value, (k, v) => {
        if (typeof v === 'number' && isNaN(v)) {
            return '__NaN';
        } else if (v === null) {
            return '__null';
        } else if (v === undefined) {
            return '__undefined';
        }

        return v;
    });
};

module.exports = PettyCache;
