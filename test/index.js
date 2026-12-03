const test = require('node:test');
const assert = require('node:assert');
const timers = require('node:timers/promises');

const memoryCache = require('memory-cache');
const redis = require('redis');

const PettyCache = require('../index.js');

const redisClient = redis.createClient();
const pettyCache = new PettyCache(redisClient);

test('petty-cache', { concurrency: true }, async (t) => {
    t.test('new PettyCache()', { concurrency: true }, async (t) => {
        t.test('new PettyCache()', async () => {
            const key = Math.random().toString();
            const newPettyCache = new PettyCache();

            const data = await newPettyCache.fetch(key, async () => ({ foo: 'bar' }));

            assert.equal(data.foo, 'bar');

            const cached = await newPettyCache.fetch(key, () => {
                throw 'This function should not be called';
            });

            assert.equal(cached.foo, 'bar');

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            const fromRedis = await newPettyCache.fetch(key, () => {
                throw 'This function should not be called';
            });

            assert.strictEqual(fromRedis.foo, 'bar');
        });

        t.test('new PettyCache(options) should pass options straight to node-redis', () => {
            const originalCreateClient = redis.createClient;
            let capturedOptions;

            redis.createClient = (options) => {
                capturedOptions = options;
                return originalCreateClient();
            };

            const newPettyCache = new PettyCache({ database: 2, password: 'secret', socket: { host: 'localhost', port: 6379 } });

            redis.createClient = originalCreateClient;

            assert(newPettyCache);
            assert.deepStrictEqual(capturedOptions, { database: 2, password: 'secret', socket: { host: 'localhost', port: 6379 } });
        });

        t.test('new PettyCache(redisClient)', async () => {
            const key = Math.random().toString();
            const redisClient = redis.createClient();
            const newPettyCache = new PettyCache(redisClient);

            const data = await newPettyCache.fetch(key, async () => ({ foo: 'bar' }));

            assert.equal(data.foo, 'bar');

            const cached = await newPettyCache.fetch(key, () => {
                throw 'This function should not be called';
            });

            assert.equal(cached.foo, 'bar');

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            const fromRedis = await newPettyCache.fetch(key, () => {
                throw 'This function should not be called';
            });

            assert.strictEqual(fromRedis.foo, 'bar');
        });
    });

    t.test('memory-cache', { concurrency: true }, async (t) => {
        t.test('memoryCache.put(key, \'\')', (t, done) => {
            const key = Math.random().toString();

            memoryCache.put(key, '', 200);
            assert(memoryCache.keys().includes(key));
            assert.strictEqual(memoryCache.get(key), '');

            // Wait for memory cache to expire
            setTimeout(() => {
                assert(!memoryCache.keys().includes(key));
                assert.strictEqual(memoryCache.get(key), null);
                done();
            }, 500);
        });

        t.test('memoryCache.put(key, 0)', (t, done) => {
            const key = Math.random().toString();

            memoryCache.put(key, 0, 200);
            assert(memoryCache.keys().includes(key));
            assert.strictEqual(memoryCache.get(key), 0);

            // Wait for memory cache to expire
            setTimeout(() => {
                assert(!memoryCache.keys().includes(key));
                assert.strictEqual(memoryCache.get(key), null);
                done();
            }, 500);
        });

        t.test('memoryCache.put(key, false)', (t, done) => {
            const key = Math.random().toString();

            memoryCache.put(key, false, 200);
            assert(memoryCache.keys().includes(key));
            assert.strictEqual(memoryCache.get(key), false);

            // Wait for memory cache to expire
            setTimeout(() => {
                assert(!memoryCache.keys().includes(key));
                assert.strictEqual(memoryCache.get(key), null);
                done();
            }, 500);
        });

        t.test('memoryCache.put(key, NaN)', (t, done) => {
            const key = Math.random().toString();

            memoryCache.put(key, NaN, 200);
            assert(memoryCache.keys().includes(key));
            assert(isNaN(memoryCache.get(key)));

            // Wait for memory cache to expire
            setTimeout(() => {
                assert(!memoryCache.keys().includes(key));
                assert.strictEqual(memoryCache.get(key), null);
                done();
            }, 500);
        });

        t.test('memoryCache.put(key, null)', (t, done) => {
            const key = Math.random().toString();

            memoryCache.put(key, null, 200);
            assert(memoryCache.keys().includes(key));
            assert.strictEqual(memoryCache.get(key), null);

            // Wait for memory cache to expire
            setTimeout(() => {
                assert(!memoryCache.keys().includes(key));
                assert.strictEqual(memoryCache.get(key), null);
                done();
            }, 500);
        });

        t.test('memoryCache.put(key, undefined)', (t, done) => {
            const key = Math.random().toString();

            memoryCache.put(key, undefined, 200);
            assert(memoryCache.keys().includes(key));
            assert.strictEqual(memoryCache.get(key), undefined);

            // Wait for memory cache to expire
            setTimeout(() => {
                assert(!memoryCache.keys().includes(key));
                assert.strictEqual(memoryCache.get(key), null);
                done();
            }, 500);
        });
    });

    t.test('PettyCache.bulkFetch', { concurrency: true }, async (t) => {
        t.test('PettyCache.bulkFetch', async () => {
            // Use per-run keys so values left in Redis by a previous test run can't expire mid-test
            const prefix = Math.random().toString();
            const keyA = `${prefix}-a`;
            const keyB = `${prefix}-b`;
            const keyC = `${prefix}-c`;
            const keyD = `${prefix}-d`;

            await pettyCache.set(keyA, 1);
            await pettyCache.set(keyB, '2');

            const values = await pettyCache.bulkFetch([keyA, keyB, keyC, keyD], async (keys) => {
                assert(keys.length === 2);

                const data = {};

                data[keyC] = [3];
                data[keyD] = { num: 4 };

                return data;
            });

            assert.strictEqual(values[keyA], 1);
            assert.strictEqual(values[keyB], '2');
            assert.strictEqual(values[keyC][0], 3);
            assert.strictEqual(values[keyD].num, 4);

            // Call bulkFetch again to ensure memory serialization is working as expected.
            const fromMemory = await pettyCache.bulkFetch([keyA, keyB, keyC, keyD], () => {
                throw 'This function should not be called';
            });

            assert.strictEqual(fromMemory[keyA], 1);
            assert.strictEqual(fromMemory[keyB], '2');
            assert.strictEqual(fromMemory[keyC][0], 3);
            assert.strictEqual(fromMemory[keyD].num, 4);

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            const fromRedis = await pettyCache.bulkFetch([keyA, keyB, keyC, keyD], () => {
                throw 'This function should not be called';
            });

            assert.strictEqual(fromRedis[keyA], 1);
            assert.strictEqual(fromRedis[keyB], '2');
            assert.strictEqual(fromRedis[keyC][0], 3);
            assert.strictEqual(fromRedis[keyD].num, 4);

            // Call bulkFetch again to ensure memory serialization is working as expected.
            const fromMemoryAgain = await pettyCache.bulkFetch([keyA, keyB, keyC, keyD], () => {
                throw 'This function should not be called';
            });

            assert.strictEqual(fromMemoryAgain[keyA], 1);
            assert.strictEqual(fromMemoryAgain[keyB], '2');
            assert.strictEqual(fromMemoryAgain[keyC][0], 3);
            assert.strictEqual(fromMemoryAgain[keyD].num, 4);
        });

        t.test('PettyCache.bulkFetch should cache null values returned by func', async () => {
            const key1 = Math.random().toString();
            const key2 = Math.random().toString();

            const values = await pettyCache.bulkFetch([key1, key2], async (keys) => {
                assert.strictEqual(keys.length, 2);
                assert(keys.some(k => k === key1));
                assert(keys.some(k => k === key2));

                const data = {};

                data[key1] = '1';
                data[key2] = null;

                return data;
            });

            assert.strictEqual(Object.keys(values).length, 2);
            assert.strictEqual(values[key1], '1');
            assert.strictEqual(values[key2], null);

            const fromMemory = await pettyCache.bulkFetch([key1, key2], () => {
                throw 'This function should not be called';
            });

            assert.strictEqual(Object.keys(fromMemory).length, 2);
            assert.strictEqual(fromMemory[key1], '1');
            assert.strictEqual(fromMemory[key2], null);

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            const fromRedis = await pettyCache.bulkFetch([key1, key2], () => {
                throw 'This function should not be called';
            });

            assert.strictEqual(Object.keys(fromRedis).length, 2);
            assert.strictEqual(fromRedis[key1], '1');
            assert.strictEqual(fromRedis[key2], null);
        });

        t.test('PettyCache.bulkFetch should return empty object when no keys are passed', async () => {
            const values = await pettyCache.bulkFetch([], () => {
                throw new Error('This function should not be called');
            });
            assert.deepEqual(values, {});
        });

        t.test('PettyCache.bulkFetch should reject if async func throws error', async () => {
            await assert.rejects(
                pettyCache.bulkFetch([Math.random().toString()], async () => {
                    throw new Error('PettyCache.bulkFetch should reject if async func throws error');
                }),
                { message: 'PettyCache.bulkFetch should reject if async func throws error' }
            );
        });

        t.test('PettyCache.bulkFetch should run func again after TTL', async () => {
            const keys = [Math.random().toString(), Math.random().toString()];
            let numberOfFuncCalls = 0;

            const func = async (keys) => {
                numberOfFuncCalls++;

                const results = {};
                results[keys[0]] = numberOfFuncCalls;
                results[keys[1]] = numberOfFuncCalls;

                return results;
            };

            const results = await pettyCache.bulkFetch(keys, func, { ttl: 6000 });

            assert.strictEqual(results[keys[0]], 1);
            assert.strictEqual(results[keys[1]], 1);

            const cached = await pettyCache.bulkGet(keys);

            assert.strictEqual(cached[keys[0]], 1);
            assert.strictEqual(cached[keys[1]], 1);

            // Wait for the TTL to expire
            await timers.setTimeout(6001);

            const expired = await pettyCache.bulkGet(keys);

            assert.strictEqual(expired[keys[0]], null);
            assert.strictEqual(expired[keys[1]], null);

            const refetched = await pettyCache.bulkFetch(keys, func, { ttl: 6000 });

            assert.strictEqual(refetched[keys[0]], 2);
            assert.strictEqual(refetched[keys[1]], 2);

            const recached = await pettyCache.bulkGet(keys);

            assert.strictEqual(recached[keys[0]], 2);
            assert.strictEqual(recached[keys[1]], 2);
        });
    });

    t.test('PettyCache.bulkGet', { concurrency: true }, async (t) => {
        t.test('PettyCache.bulkGet should return values', async () => {
            const key1 = Math.random().toString();
            const key2 = Math.random().toString();
            const key3 = Math.random().toString();

            await pettyCache.set(key1, '1');
            await pettyCache.set(key2, '2');
            await pettyCache.set(key3, '3');

            const values = await pettyCache.bulkGet([key1, key2, key3]);

            assert.strictEqual(Object.keys(values).length, 3);
            assert.strictEqual(values[key1], '1');
            assert.strictEqual(values[key2], '2');
            assert.strictEqual(values[key3], '3');

            // Call bulkGet again while values are still in memory cache
            const fromMemory = await pettyCache.bulkGet([key1, key2, key3]);

            assert.strictEqual(Object.keys(fromMemory).length, 3);
            assert.strictEqual(fromMemory[key1], '1');
            assert.strictEqual(fromMemory[key2], '2');
            assert.strictEqual(fromMemory[key3], '3');

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            // Ensure keys are still in Redis
            const fromRedis = await pettyCache.bulkGet([key1, key2, key3]);

            assert.strictEqual(Object.keys(fromRedis).length, 3);
            assert.strictEqual(fromRedis[key1], '1');
            assert.strictEqual(fromRedis[key2], '2');
            assert.strictEqual(fromRedis[key3], '3');
        });

        t.test('PettyCache.bulkGet should return null for missing keys', async () => {
            const key1 = Math.random().toString();
            const key2 = Math.random().toString();
            const key3 = Math.random().toString();

            await pettyCache.set(key1, '1');
            await pettyCache.set(key2, '2');

            const values = await pettyCache.bulkGet([key1, key2, key3]);

            assert.strictEqual(Object.keys(values).length, 3);
            assert.strictEqual(values[key1], '1');
            assert.strictEqual(values[key2], '2');
            assert.strictEqual(values[key3], null);

            // Call bulkGet again while values are still in memory cache
            const fromMemory = await pettyCache.bulkGet([key1, key2, key3]);

            assert.strictEqual(Object.keys(fromMemory).length, 3);
            assert.strictEqual(fromMemory[key1], '1');
            assert.strictEqual(fromMemory[key2], '2');
            assert.strictEqual(fromMemory[key3], null);

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            // Ensure keys are still in Redis
            const fromRedis = await pettyCache.bulkGet([key1, key2, key3]);

            assert.strictEqual(Object.keys(fromRedis).length, 3);
            assert.strictEqual(fromRedis[key1], '1');
            assert.strictEqual(fromRedis[key2], '2');
            assert.strictEqual(fromRedis[key3], null);
        });

        t.test('PettyCache.bulkGet should correctly handle falsy values', async () => {
            const key1 = Math.random().toString();
            const key2 = Math.random().toString();
            const key3 = Math.random().toString();
            const key4 = Math.random().toString();
            const key5 = Math.random().toString();
            const key6 = Math.random().toString();
            const values = {};

            values[key1] = '';
            values[key2] = 0;
            values[key3] = false;
            values[key4] = NaN;
            values[key5] = null;
            values[key6] = undefined;

            await Promise.all(Object.keys(values).map(key => pettyCache.set(key, values[key], { ttl: 6000 })));

            const keys = Object.keys(values);

            // Add an additional key to check handling of missing keys
            const key7 = Math.random().toString();
            keys.push(key7);

            const data = await pettyCache.bulkGet(keys);

            assert.strictEqual(keys.length, 7);
            assert.strictEqual(Object.keys(data).length, 7);
            assert.strictEqual(data[key1], '');
            assert.strictEqual(data[key2], 0);
            assert.strictEqual(data[key3], false);
            assert.strictEqual(typeof data[key4], 'number');
            assert(isNaN(data[key4]));
            assert.strictEqual(data[key5], null);
            assert.strictEqual(data[key6], undefined);
            assert.strictEqual(data[key7], null);

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            // Ensure keys are still in Redis
            const fromRedis = await pettyCache.bulkGet(keys);

            assert.strictEqual(Object.keys(fromRedis).length, 7);
            assert.strictEqual(fromRedis[key1], '');
            assert.strictEqual(fromRedis[key2], 0);
            assert.strictEqual(fromRedis[key3], false);
            assert.strictEqual(typeof fromRedis[key4], 'number');
            assert(isNaN(fromRedis[key4]));
            assert.strictEqual(fromRedis[key5], null);
            assert.strictEqual(fromRedis[key6], undefined);
            assert.strictEqual(fromRedis[key7], null);

            // Wait for Redis cache to expire
            await timers.setTimeout(6001);

            // Ensure keys are not in Redis
            const expired = await pettyCache.bulkGet(keys);

            assert.strictEqual(Object.keys(expired).length, 7);
            assert.strictEqual(expired[key1], null);
            assert.strictEqual(expired[key2], null);
            assert.strictEqual(expired[key3], null);
            assert.strictEqual(expired[key4], null);
            assert.strictEqual(expired[key5], null);
            assert.strictEqual(expired[key6], null);
            assert.strictEqual(expired[key7], null);
        });

        t.test('PettyCache.bulkGet should return empty object when no keys are passed', async () => {
            const values = await pettyCache.bulkGet([]);
            assert.deepEqual(values, {});
        });
    });

    t.test('PettyCache.bulkSet', { concurrency: true }, async (t) => {
        t.test('PettyCache.bulkSet should set values', async () => {
            const key1 = Math.random().toString();
            const key2 = Math.random().toString();
            const key3 = Math.random().toString();
            const values = {};

            values[key1] = '1';
            values[key2] = 2;
            values[key3] = '3';

            await pettyCache.bulkSet(values);

            assert.strictEqual(await pettyCache.get(key1), '1');
            assert.strictEqual(await pettyCache.get(key2), 2);
            assert.strictEqual(await pettyCache.get(key3), '3');

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            assert.strictEqual(await pettyCache.get(key1), '1');
            assert.strictEqual(await pettyCache.get(key2), 2);
            assert.strictEqual(await pettyCache.get(key3), '3');
        });

        t.test('PettyCache.bulkSet should set values with the specified TTL option', async () => {
            const key1 = Math.random().toString();
            const key2 = Math.random().toString();
            const key3 = Math.random().toString();
            const values = {};

            values[key1] = '1';
            values[key2] = 2;
            values[key3] = '3';

            await pettyCache.bulkSet(values, { ttl: 6000 });

            assert.strictEqual(await pettyCache.get(key1), '1');
            assert.strictEqual(await pettyCache.get(key2), 2);
            assert.strictEqual(await pettyCache.get(key3), '3');

            // Wait for Redis cache to expire
            await timers.setTimeout(6001);

            assert.strictEqual(await pettyCache.get(key1), null);
            assert.strictEqual(await pettyCache.get(key2), null);
            assert.strictEqual(await pettyCache.get(key3), null);
        });

        t.test('PettyCache.bulkSet should set values with the specified TTL option using max and min', async () => {
            const key1 = Math.random().toString();
            const key2 = Math.random().toString();
            const key3 = Math.random().toString();
            const values = {};

            values[key1] = '1';
            values[key2] = 2;
            values[key3] = '3';

            await pettyCache.bulkSet(values, { ttl: { max: 7000, min: 6000 } });

            assert.strictEqual(await pettyCache.get(key1), '1');
            assert.strictEqual(await pettyCache.get(key2), 2);
            assert.strictEqual(await pettyCache.get(key3), '3');

            // Wait for Redis cache to expire
            await timers.setTimeout(7001);

            assert.strictEqual(await pettyCache.get(key1), null);
            assert.strictEqual(await pettyCache.get(key2), null);
            assert.strictEqual(await pettyCache.get(key3), null);
        });

        t.test('PettyCache.bulkSet should set values with the specified TTL option using max only', async () => {
            const key1 = Math.random().toString();
            const key2 = Math.random().toString();
            const key3 = Math.random().toString();
            const values = {};

            values[key1] = '1';
            values[key2] = 2;
            values[key3] = '3';

            await pettyCache.bulkSet(values, { ttl: { max: 10000 } });

            assert.strictEqual(await pettyCache.get(key1), '1');
        });

        t.test('PettyCache.bulkSet should set values with the specified TTL option using min only', async () => {
            const key1 = Math.random().toString();
            const key2 = Math.random().toString();
            const key3 = Math.random().toString();
            const values = {};

            values[key1] = '1';
            values[key2] = 2;
            values[key3] = '3';

            await pettyCache.bulkSet(values, { ttl: { min: 6000 } });

            assert.strictEqual(await pettyCache.get(key1), '1');
        });
    });

    t.test('PettyCache.del', { concurrency: true }, async (t) => {
        t.test('PettyCache.del', async () => {
            const key = Math.random().toString();

            await pettyCache.set(key, key.split('').reverse().join(''));

            assert.strictEqual(await pettyCache.get(key), key.split('').reverse().join(''));

            await pettyCache.del(key);

            assert.strictEqual(await pettyCache.get(key), null);

            // Deleting a key that no longer exists should not error
            await pettyCache.del(key);
        });
    });

    t.test('PettyCache.fetch', { concurrency: true }, async (t) => {
        t.test('PettyCache.fetch', async () => {
            const key = Math.random().toString();

            const data = await pettyCache.fetch(key, async () => ({ foo: 'bar' }));

            assert.equal(data.foo, 'bar');

            const fromMemory = await pettyCache.fetch(key, () => {
                throw 'This function should not be called';
            });

            assert.equal(fromMemory.foo, 'bar');

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            const fromRedis = await pettyCache.fetch(key, () => {
                throw 'This function should not be called';
            });

            assert.strictEqual(fromRedis.foo, 'bar');
        });

        t.test('PettyCache.fetch should cache null values returned by func', async () => {
            const key = Math.random().toString();

            const data = await pettyCache.fetch(key, async () => null);

            assert.strictEqual(data, null);

            const fromMemory = await pettyCache.fetch(key, () => {
                throw 'This function should not be called';
            });

            assert.strictEqual(fromMemory, null);

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            const fromRedis = await pettyCache.fetch(key, () => {
                throw 'This function should not be called';
            });

            assert.strictEqual(fromRedis, null);
        });

        t.test('PettyCache.fetch should cache undefined values returned by func', async () => {
            const key = Math.random().toString();

            const data = await pettyCache.fetch(key, async () => undefined);

            assert.strictEqual(data, undefined);

            const fromMemory = await pettyCache.fetch(key, () => {
                throw 'This function should not be called';
            });

            assert.strictEqual(fromMemory, undefined);

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            const fromRedis = await pettyCache.fetch(key, () => {
                throw 'This function should not be called';
            });

            assert.strictEqual(fromRedis, undefined);
        });

        t.test('PettyCache.fetch should lock around func', async () => {
            const key = Math.random().toString();
            let numberOfFuncCalls = 0;

            const func = async () => {
                await timers.setTimeout(100);
                return ++numberOfFuncCalls;
            };

            const results = await Promise.all(Array.from({ length: 10 }, () => pettyCache.fetch(key, func)));

            results.forEach(data => assert.equal(data, 1));
        });

        t.test('PettyCache.fetch should run func again after TTL', async () => {
            const key = Math.random().toString();
            let numberOfFuncCalls = 0;

            const func = async () => {
                await timers.setTimeout(100);
                return ++numberOfFuncCalls;
            };

            const data = await pettyCache.fetch(key, func, { ttl: 6000 });

            assert.equal(data, 1);

            // Wait for the TTL to expire
            await timers.setTimeout(6001);

            const refetched = await pettyCache.fetch(key, func, { ttl: 6000 });

            assert.equal(refetched, 2);

            const cached = await pettyCache.fetch(key, func, { ttl: 6000 });

            assert.equal(cached, 2);
        });

        t.test('PettyCache.fetch should support a sync func', async () => {
            const key = Math.random().toString();

            const data = await pettyCache.fetch(key, () => {
                return { foo: 'bar' };
            });

            assert.equal(data.foo, 'bar');

            const fromMemory = await pettyCache.fetch(key, () => {
                throw 'This function should not be called';
            });

            assert.equal(fromMemory.foo, 'bar');

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            const fromRedis = await pettyCache.fetch(key, () => {
                throw 'This function should not be called';
            });

            assert.strictEqual(fromRedis.foo, 'bar');
        });

        t.test('PettyCache.fetch should reject if async func throws error', async () => {
            await assert.rejects(
                pettyCache.fetch(Math.random().toString(), async () => {
                    throw new Error('PettyCache.fetch should reject if async func throws error');
                }),
                { message: 'PettyCache.fetch should reject if async func throws error' }
            );
        });
    });

    t.test('PettyCache.fetchAndRefresh', { concurrency: true }, async (t) => {
        t.test('PettyCache.fetchAndRefresh', async () => {
            const key = Math.random().toString();

            const data = await pettyCache.fetchAndRefresh(key, async () => ({ foo: 'bar' }));

            assert.equal(data.foo, 'bar');

            const fromMemory = await pettyCache.fetchAndRefresh(key, () => {
                throw 'This function should not be called';
            });

            assert.equal(fromMemory.foo, 'bar');

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            const fromRedis = await pettyCache.fetchAndRefresh(key, () => {
                throw 'This function should not be called';
            });

            assert.strictEqual(fromRedis.foo, 'bar');
        });

        t.test('PettyCache.fetchAndRefresh should run func again to refresh', async () => {
            const key = Math.random().toString();
            let numberOfFuncCalls = 0;

            const func = async () => {
                await timers.setTimeout(100);
                return ++numberOfFuncCalls;
            };

            const data = await pettyCache.fetchAndRefresh(key, func, { ttl: 6000 });

            assert.equal(data, 1);

            // Wait for the background refresh interval (ttl.min / 2)
            await timers.setTimeout(3001);

            const refreshed = await pettyCache.fetchAndRefresh(key, func, { ttl: 6000 });

            assert.equal(refreshed, 2);

            const cached = await pettyCache.fetchAndRefresh(key, func, { ttl: 6000 });

            assert.equal(cached, 2);
        });

        t.test('PettyCache.fetchAndRefresh should not allow multiple clients to execute func at the same time', async () => {
            const key = Math.random().toString();
            let numberOfFuncCalls = 0;

            const func = async () => {
                await timers.setTimeout(100);
                return ++numberOfFuncCalls;
            };

            const data = await pettyCache.fetchAndRefresh(key, func, { ttl: 6000 });

            assert.equal(data, 1);

            const pettyCache2 = new PettyCache(redisClient);

            const data2 = await pettyCache2.fetchAndRefresh(key, func, { ttl: 6000 });

            assert.equal(data2, 1);

            // Wait for the background refresh; the interval mutex should allow only one client to refresh
            await timers.setTimeout(5001);

            const refreshed = await pettyCache.fetchAndRefresh(key, func, { ttl: 6000 });

            assert.equal(refreshed, 2);

            const refreshed2 = await pettyCache2.fetchAndRefresh(key, func, { ttl: 6000 });

            assert.equal(refreshed2, 2);
        });

        t.test('PettyCache.fetchAndRefresh should reject if func throws error', async () => {
            const key = Math.random().toString();

            const func = async () => {
                throw new Error('PettyCache.fetchAndRefresh should reject if func throws error');
            };

            await assert.rejects(
                pettyCache.fetchAndRefresh(key, func, { ttl: 6000 }),
                { message: 'PettyCache.fetchAndRefresh should reject if func throws error' }
            );

            // Wait past a refresh interval; failed refreshes are swallowed and fetch fails again
            await timers.setTimeout(3001);

            await assert.rejects(
                pettyCache.fetchAndRefresh(key, func, { ttl: 6000 }),
                { message: 'PettyCache.fetchAndRefresh should reject if func throws error' }
            );
        });
    });

    t.test('PettyCache.get', { concurrency: true }, async (t) => {
        t.test('PettyCache.get should return value', async () => {
            const key = Math.random().toString();

            await pettyCache.set(key, 'hello world');

            assert.equal(await pettyCache.get(key), 'hello world');

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            assert.equal(await pettyCache.get(key), 'hello world');
        });

        t.test('PettyCache.get should return null for missing keys', async () => {
            const key = Math.random().toString();

            assert.strictEqual(await pettyCache.get(key), null);
            assert.strictEqual(await pettyCache.get(key), null);
        });
    });

    t.test('PettyCache.mutex', { concurrency: true }, async (t) => {
        t.test('PettyCache.mutex.lock', { concurrency: true }, async (t) => {
            t.test('PettyCache.mutex.lock should lock for 1 second by default', async () => {
                const key = Math.random().toString();

                await pettyCache.mutex.lock(key);

                try {
                    await pettyCache.mutex.lock(key);
                    assert.fail('Should have thrown an error');
                } catch(err) {
                    assert.notStrictEqual(err.message, 'Should have thrown an error');
                    assert(err);
                }

                await timers.setTimeout(1001);

                await pettyCache.mutex.lock(key);
            });

            t.test('PettyCache.mutex.lock should lock for 2 seconds when ttl parameter is specified', async () => {
                const key = Math.random().toString();

                await pettyCache.mutex.lock(key, { ttl: 2000 });

                try {
                    await pettyCache.mutex.lock(key);
                    assert.fail('Should have thrown an error');
                } catch(err) {
                    assert.notStrictEqual(err.message, 'Should have thrown an error');
                    assert(err);
                }

                await timers.setTimeout(1001);

                try {
                    await pettyCache.mutex.lock(key);
                    assert.fail('Should have thrown an error');
                } catch(err) {
                    assert.notStrictEqual(err.message, 'Should have thrown an error');
                    assert(err);
                }

                await timers.setTimeout(1001);

                await pettyCache.mutex.lock(key);
            });

            t.test('PettyCache.mutex.lock should acquire a lock after retries', async () => {
                const key = Math.random().toString();

                await pettyCache.mutex.lock(key, { ttl: 2000 });

                try {
                    await pettyCache.mutex.lock(key);
                    assert.fail('Should have thrown an error');
                } catch(err) {
                    assert.notStrictEqual(err.message, 'Should have thrown an error');
                    assert(err);
                }

                await pettyCache.mutex.lock(key, { retry: { interval: 500, times: 10 } });
            });

            t.test('PettyCache.mutex.lock should release the lock when an await using block throws', async () => {
                const key = Math.random().toString();

                await assert.rejects(async () => {
                    await using lock = await pettyCache.mutex.lock(key, { ttl: 10000 });

                    throw new Error('Work failed');
                }, { message: 'Work failed' });

                await pettyCache.mutex.lock(key);
            });

            t.test('PettyCache.mutex.lock should acquire a lock after the previous handle is disposed', async () => {
                const key = Math.random().toString();

                {
                    await using lock = await pettyCache.mutex.lock(key, { ttl: 10000 });

                    await assert.rejects(pettyCache.mutex.lock(key));
                }

                await pettyCache.mutex.lock(key);
            });

            t.test('PettyCache.mutex.lock handle should not release a newer holder\'s lock after its own lock expired', async () => {
                const key = Math.random().toString();

                const expiredLock = await pettyCache.mutex.lock(key, { ttl: 100 });

                // Wait for the lock to expire, then let a newer holder acquire it
                await timers.setTimeout(200);

                await pettyCache.mutex.lock(key, { ttl: 10000 });

                await expiredLock[Symbol.asyncDispose]();

                // The newer holder still has the lock
                await assert.rejects(pettyCache.mutex.lock(key));
            });
        });

        t.test('PettyCache.mutex.unlock', { concurrency: true }, async (t) => {
            t.test('PettyCache.mutex.unlock should unlock', async () => {
                const key = Math.random().toString();

                await pettyCache.mutex.lock(key, { ttl: 10000 });

                try {
                    await pettyCache.mutex.lock(key);
                    assert.fail('Should have thrown an error');
                } catch(err) {
                    assert.notStrictEqual(err.message, 'Should have thrown an error');
                    assert(err);
                }

                await pettyCache.mutex.unlock(key);
                await pettyCache.mutex.lock(key);
            });
        });
    });

    t.test('PettyCache.patch', { concurrency: true }, async (t) => {
        t.test('PettyCache.patch should update the values of given object keys', async () => {
            const key = Math.random().toString();

            await pettyCache.set(key, { a: 1, b: 2, c: 3 });
            await pettyCache.patch(key, { b: 4, c: 5 });
            const data = await pettyCache.get(key);
            assert.deepEqual(data, { a: 1, b: 4, c: 5 });
        });

        t.test('PettyCache.patch should reject if the key does not exist', async () => {
            await assert.rejects(() => pettyCache.patch(Math.random().toString(), { b: 3 }), { message: /does not exist/ });
        });

        t.test('PettyCache.patch should update the values of given object keys with options', async () => {
            const key = Math.random().toString();

            await pettyCache.set(key, { a: 1, b: 2, c: 3 });
            await pettyCache.patch(key, { b: 4, c: 5 }, { ttl: 6000 });
            const data = await pettyCache.get(key);
            assert.deepEqual(data, { a: 1, b: 4, c: 5 });
        });
    });

    t.test('PettyCache.semaphore', { concurrency: true }, async (t) => {
        t.test('PettyCache.semaphore.acquireLock', { concurrency: true }, async (t) => {
            t.test('should wait while another operation holds the semaphore', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key);

                const start = Date.now();

                await pettyCache.mutex.lock(`lock:${key}`, { ttl: 500 });

                assert.equal(await pettyCache.semaphore.acquireLock(key), 0);
                assert(Date.now() - start >= 400);
            });

            t.test('should reclaim a slot v5 stored with a null ttl, but not a consumed slot', async () => {
                const key = Math.random().toString();

                await redisClient.set(key, JSON.stringify([
                    { status: 'consumed' },
                    { status: 'acquired', ttl: `${Date.now()}1000` },
                    { status: 'acquired', ttl: null }
                ]));

                assert.equal(await pettyCache.semaphore.acquireLock(key), 2);

                await assert.rejects(
                    pettyCache.semaphore.acquireLock(key),
                    { message: `Semaphore ${key} doesn't have any available slots.` }
                );
            });

            t.test('should reject a ttl that is not a number', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key);

                for (const ttl of [undefined, NaN, Infinity, '1000']) {
                    await assert.rejects(
                        pettyCache.semaphore.acquireLock(key, { ttl }),
                        { message: `TTL ${ttl} is invalid.` }
                    );
                }

                assert.deepEqual(await pettyCache.semaphore.retrieveOrCreate(key), [{ status: 'available' }]);
            });

            t.test('should aquire a lock', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key, { size: 10 });

                assert.equal(await pettyCache.semaphore.acquireLock(key), 0);
                assert.equal(await pettyCache.semaphore.acquireLock(key), 1);
            });

            t.test('should not aquire a lock', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key);

                assert.equal(await pettyCache.semaphore.acquireLock(key), 0);

                await assert.rejects(
                    pettyCache.semaphore.acquireLock(key),
                    { message: `Semaphore ${key} doesn't have any available slots.` }
                );
            });

            t.test('should aquire a lock after ttl', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key);

                assert.equal(await pettyCache.semaphore.acquireLock(key), 0);

                await assert.rejects(pettyCache.semaphore.acquireLock(key));

                await timers.setTimeout(1001);

                assert.equal(await pettyCache.semaphore.acquireLock(key), 0);
            });

            t.test('should aquire a lock with specified options', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key, { size: 10 });

                await pettyCache.semaphore.acquireLock(key);

                await timers.setTimeout(1000);

                const index = await pettyCache.semaphore.acquireLock(key, { retry: { interval: 500, times: 10 }, ttl: 500 });

                assert.equal(index, 1);
            });

            t.test('should fail if the semaphore does not exist', async () => {
                const key = Math.random().toString();

                await assert.rejects(
                    pettyCache.semaphore.acquireLock(key, {}),
                    { message: `Semaphore ${key} doesn't exist.` }
                );
            });
        });

        t.test('PettyCache.semaphore.acquireLocks', { concurrency: true }, async (t) => {
            t.test('should acquire a lock in every semaphore', async () => {
                const keys = [Math.random().toString(), Math.random().toString()];

                await pettyCache.semaphore.retrieveOrCreate(keys[0], { size: 2 });
                await pettyCache.semaphore.retrieveOrCreate(keys[1]);

                assert.deepEqual(await pettyCache.semaphore.acquireLocks(keys), [0, 0]);
                assert.deepEqual(await pettyCache.semaphore.acquireLocks([keys[0]]), [1]);

                await assert.rejects(pettyCache.semaphore.acquireLock(keys[1]));
            });

            t.test('should not acquire any locks when a semaphore has no available slots', async () => {
                const keys = [Math.random().toString(), Math.random().toString()];

                await pettyCache.semaphore.retrieveOrCreate(keys[0]);
                await pettyCache.semaphore.retrieveOrCreate(keys[1]);

                assert.equal(await pettyCache.semaphore.acquireLock(keys[1]), 0);

                await assert.rejects(
                    pettyCache.semaphore.acquireLocks(keys),
                    { message: `Semaphore ${keys[1]} doesn't have any available slots.` }
                );

                assert.equal(await pettyCache.semaphore.acquireLock(keys[0]), 0);
            });

            t.test('should acquire a lock for each time a key is listed', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key, { size: 2 });

                assert.deepEqual(await pettyCache.semaphore.acquireLocks([key, key]), [0, 1]);

                await assert.rejects(
                    pettyCache.semaphore.acquireLocks([key]),
                    { message: `Semaphore ${key} doesn't have any available slots.` }
                );
            });

            t.test('should acquire a lock after ttl', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key);

                assert.deepEqual(await pettyCache.semaphore.acquireLocks([key], { ttl: 500 }), [0]);

                await assert.rejects(pettyCache.semaphore.acquireLocks([key]));

                await timers.setTimeout(501);

                assert.deepEqual(await pettyCache.semaphore.acquireLocks([key]), [0]);
            });

            t.test('should retry until every semaphore has an available slot', async () => {
                const keys = [Math.random().toString(), Math.random().toString()];

                await pettyCache.semaphore.retrieveOrCreate(keys[0]);
                await pettyCache.semaphore.retrieveOrCreate(keys[1]);

                await pettyCache.semaphore.acquireLock(keys[1], { ttl: 500 });

                assert.deepEqual(await pettyCache.semaphore.acquireLocks(keys, { retry: { interval: 200, times: 10 } }), [0, 0]);
            });

            t.test('should wait while another operation holds a semaphore', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key);

                const start = Date.now();

                await pettyCache.mutex.lock(`lock:${key}`, { ttl: 500 });

                assert.deepEqual(await pettyCache.semaphore.acquireLocks([key]), [0]);
                assert(Date.now() - start >= 400);
            });

            t.test('should not take any slot while another operation holds a later semaphore', async () => {
                const keys = [Math.random().toString(), Math.random().toString()];

                await pettyCache.semaphore.retrieveOrCreate(keys[0]);
                await pettyCache.semaphore.retrieveOrCreate(keys[1]);

                const start = Date.now();

                await pettyCache.mutex.lock(`lock:${keys[1]}`, { ttl: 500 });

                const acquired = pettyCache.semaphore.acquireLocks(keys);

                await timers.setTimeout(200);

                assert.deepEqual(await pettyCache.semaphore.retrieveOrCreate(keys[0]), [{ status: 'available' }]);
                assert.deepEqual(await acquired, [0, 0]);
                assert(Date.now() - start >= 400);
            });

            t.test('should resolve with the indexes in the order of the keys', async () => {
                const keys = [Math.random().toString(), Math.random().toString()];

                await pettyCache.semaphore.retrieveOrCreate(keys[0], { size: 2 });
                await pettyCache.semaphore.retrieveOrCreate(keys[1], { size: 2 });

                assert.equal(await pettyCache.semaphore.acquireLock(keys[0]), 0);
                assert.deepEqual(await pettyCache.semaphore.acquireLocks(keys), [1, 0]);
            });

            t.test('should time a lock from when it is acquired, not from when the caller started waiting', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key);
                await pettyCache.mutex.lock(`lock:${key}`, { ttl: 500 });

                assert.deepEqual(await pettyCache.semaphore.acquireLocks([key], { ttl: 300 }), [0]);

                await assert.rejects(
                    pettyCache.semaphore.acquireLock(key),
                    { message: `Semaphore ${key} doesn't have any available slots.` }
                );
            });

            t.test('should fail if another operation holds a semaphore for too long', { timeout: 30000 }, async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key);
                await pettyCache.mutex.lock(`lock:${key}`, { ttl: 15000 });

                await assert.rejects(
                    pettyCache.semaphore.acquireLocks([key]),
                    { message: `Semaphore ${key} is locked.` }
                );
            });

            t.test('should resolve with no locks when no keys are given', async () => {
                assert.deepEqual(await pettyCache.semaphore.acquireLocks([]), []);
            });

            t.test('should fail if a semaphore does not exist', async () => {
                const keys = [Math.random().toString(), Math.random().toString()];

                await pettyCache.semaphore.retrieveOrCreate(keys[0]);

                await assert.rejects(
                    pettyCache.semaphore.acquireLocks(keys),
                    { message: `Semaphore ${keys[1]} doesn't exist.` }
                );

                assert.equal(await pettyCache.semaphore.acquireLock(keys[0]), 0);
            });
        });

        t.test('PettyCache.semaphore.consumeLock', { concurrency: true }, async (t) => {
            t.test('should wait while another operation holds the semaphore', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key, { size: 2 });

                assert.equal(await pettyCache.semaphore.acquireLock(key), 0);

                const start = Date.now();

                await pettyCache.mutex.lock(`lock:${key}`, { ttl: 500 });
                await pettyCache.semaphore.consumeLock(key, 0);

                assert(Date.now() - start >= 400);
                assert.equal(await pettyCache.semaphore.acquireLock(key), 1);
                await assert.rejects(pettyCache.semaphore.acquireLock(key));
            });

            t.test('should fail to consume a lock at a negative, fractional or missing index', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key, { size: 2 });

                for (const index of [-1, 0.5, undefined, null]) {
                    await assert.rejects(
                        pettyCache.semaphore.consumeLock(key, index),
                        { message: `Index ${index} for semaphore ${key} is invalid.` }
                    );
                }

                assert.deepEqual(await pettyCache.semaphore.retrieveOrCreate(key), [{ status: 'available' }, { status: 'available' }]);
            });

            t.test('should consume a lock', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key, { size: 2 });

                assert.equal(await pettyCache.semaphore.acquireLock(key), 0);
                assert.equal(await pettyCache.semaphore.acquireLock(key), 1);

                await assert.rejects(pettyCache.semaphore.acquireLock(key));

                await pettyCache.semaphore.consumeLock(key, 0);

                await assert.rejects(pettyCache.semaphore.acquireLock(key));
            });

            t.test('should ensure at least one lock is not consumed', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key, { size: 2 });

                assert.equal(await pettyCache.semaphore.acquireLock(key), 0);
                assert.equal(await pettyCache.semaphore.acquireLock(key), 1);

                await assert.rejects(pettyCache.semaphore.acquireLock(key));

                await pettyCache.semaphore.consumeLock(key, 0);
                await pettyCache.semaphore.consumeLock(key, 1);

                assert.equal(await pettyCache.semaphore.acquireLock(key), 1);
            });

            t.test('should fail if the semaphore does not exist', async () => {
                const key = Math.random().toString();

                await assert.rejects(
                    pettyCache.semaphore.consumeLock(key, 0),
                    { message: `Semaphore ${key} doesn't exist.` }
                );
            });

            t.test('should fail if index is larger than semaphore', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key, { size: 2 });

                assert.equal(await pettyCache.semaphore.acquireLock(key), 0);

                await assert.rejects(
                    pettyCache.semaphore.consumeLock(key, 10),
                    { message: `Index 10 for semaphore ${key} is invalid.` }
                );
            });
        });

        t.test('PettyCache.semaphore.consumeLocks', { concurrency: true }, async (t) => {
            t.test('should consume a lock in every semaphore', async () => {
                const keys = [Math.random().toString(), Math.random().toString()];

                await pettyCache.semaphore.retrieveOrCreate(keys[0], { size: 2 });
                await pettyCache.semaphore.retrieveOrCreate(keys[1], { size: 2 });

                const indexes = await pettyCache.semaphore.acquireLocks(keys);

                await pettyCache.semaphore.consumeLocks(keys, indexes);

                for (const key of keys) {
                    assert.deepEqual(await pettyCache.semaphore.retrieveOrCreate(key), [{ status: 'consumed' }, { status: 'available' }]);
                }

                assert.deepEqual(await pettyCache.semaphore.acquireLocks(keys), [1, 1]);

                await assert.rejects(
                    pettyCache.semaphore.acquireLocks([keys[0]]),
                    { message: `Semaphore ${keys[0]} doesn't have any available slots.` }
                );
            });

            t.test('should fail if a semaphore does not exist', async () => {
                const key = Math.random().toString();

                await assert.rejects(
                    pettyCache.semaphore.consumeLocks([key], [0]),
                    { message: `Semaphore ${key} doesn't exist.` }
                );
            });

            t.test('should consume every other lock before it rejects', async () => {
                const keys = [Math.random().toString(), Math.random().toString()];
                const missing = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(keys[0], { size: 2 });
                await pettyCache.semaphore.retrieveOrCreate(keys[1], { size: 2 });

                const indexes = await pettyCache.semaphore.acquireLocks(keys);
                const start = Date.now();

                await pettyCache.mutex.lock(`lock:${keys[0]}`, { ttl: 500 });

                await assert.rejects(
                    pettyCache.semaphore.consumeLocks([keys[0], missing, keys[1]], [indexes[0], 0, indexes[1]]),
                    { message: `Semaphore ${missing} doesn't exist.` }
                );

                assert(Date.now() - start >= 400);

                for (const key of keys) {
                    assert.deepEqual(await pettyCache.semaphore.retrieveOrCreate(key), [{ status: 'consumed' }, { status: 'available' }]);
                }
            });
        });

        t.test('PettyCache.semaphore.expand', { concurrency: true }, async (t) => {
            t.test('should wait while another operation holds the semaphore', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key);

                const start = Date.now();

                await pettyCache.mutex.lock(`lock:${key}`, { ttl: 500 });
                await pettyCache.semaphore.expand(key, 2);

                assert(Date.now() - start >= 400);
                assert.equal((await pettyCache.semaphore.retrieveOrCreate(key)).length, 2);
            });

            t.test('should reject a size that is not a whole number up to 100,000', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key);

                for (const [size, shown] of [[Infinity, 'Infinity'], [NaN, 'NaN'], [2.5, '2.5'], [undefined, 'NaN'], ['abc', 'NaN'], [1e10, '10000000000'], [100001, '100001']]) {
                    await assert.rejects(
                        pettyCache.semaphore.expand(key, size),
                        { message: `Size ${shown} for semaphore ${key} is invalid.` }
                    );
                }

                assert.deepEqual(await pettyCache.semaphore.retrieveOrCreate(key), [{ status: 'available' }]);
            });

            t.test('should expand a pool to 100,000 slots', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key);
                await pettyCache.semaphore.expand(key, 100000);

                assert.equal((await pettyCache.semaphore.retrieveOrCreate(key)).length, 100000);

                await redisClient.del(key);
            });

            t.test('should convert the size to a number', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key);
                await pettyCache.semaphore.expand(key, '4');

                assert.equal((await pettyCache.semaphore.retrieveOrCreate(key)).length, 4);
            });

            t.test('should increase the size of a semaphore pool', async () => {
                const key = Math.random().toString();

                const pool = await pettyCache.semaphore.retrieveOrCreate(key, { size: 2 });

                assert.strictEqual(pool.length, 2);

                await pettyCache.semaphore.expand(key, 3);

                const expanded = await pettyCache.semaphore.retrieveOrCreate(key, { size: 2 });

                assert.strictEqual(expanded.length, 3);
            });

            t.test('should refuse to shrink a pool', async () => {
                const key = Math.random().toString();

                const pool = await pettyCache.semaphore.retrieveOrCreate(key, { size: 2 });

                assert.strictEqual(pool.length, 2);

                await assert.rejects(
                    pettyCache.semaphore.expand(key, 1),
                    { message: 'Cannot shrink pool, size is 2 and you requested a size of 1.' }
                );

                await assert.rejects(
                    pettyCache.semaphore.expand(key, 1.5),
                    { message: 'Cannot shrink pool, size is 2 and you requested a size of 1.5.' }
                );
            });

            t.test('should succeed if pool size is already equal to the specified size', async () => {
                const key = Math.random().toString();

                const pool = await pettyCache.semaphore.retrieveOrCreate(key, { size: 2 });

                assert.strictEqual(pool.length, 2);

                await pettyCache.semaphore.expand(key, 2);

                const unchanged = await pettyCache.semaphore.retrieveOrCreate(key, { size: 2 });

                assert.strictEqual(unchanged.length, 2);
            });

            t.test('should fail if the semaphore does not exist', async () => {
                const key = Math.random().toString();

                await assert.rejects(
                    pettyCache.semaphore.expand(key, 10),
                    { message: `Semaphore ${key} doesn't exist.` }
                );
            });
        });

        t.test('PettyCache.semaphore.releaseLock', { concurrency: true }, async (t) => {
            t.test('should wait while another operation holds the semaphore', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key);

                assert.equal(await pettyCache.semaphore.acquireLock(key), 0);

                const start = Date.now();

                await pettyCache.mutex.lock(`lock:${key}`, { ttl: 500 });
                await pettyCache.semaphore.releaseLock(key, 0);

                assert(Date.now() - start >= 400);
                assert.equal(await pettyCache.semaphore.acquireLock(key), 0);
            });

            t.test('should fail to release a lock at a negative, fractional or missing index', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key, { size: 2 });

                for (const index of [-1, 0.5, undefined, null]) {
                    await assert.rejects(
                        pettyCache.semaphore.releaseLock(key, index),
                        { message: `Index ${index} for semaphore ${key} is invalid.` }
                    );
                }

                assert.deepEqual(await pettyCache.semaphore.retrieveOrCreate(key), [{ status: 'available' }, { status: 'available' }]);
            });

            t.test('should release a lock', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key);

                assert.equal(await pettyCache.semaphore.acquireLock(key), 0);

                await assert.rejects(pettyCache.semaphore.acquireLock(key));

                await pettyCache.semaphore.releaseLock(key, 0);

                assert.equal(await pettyCache.semaphore.acquireLock(key), 0);
            });

            t.test('should fail to release a lock outside of the semaphore size', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key);

                assert.equal(await pettyCache.semaphore.acquireLock(key), 0);

                await assert.rejects(
                    pettyCache.semaphore.releaseLock(key, 10),
                    { message: `Index 10 for semaphore ${key} is invalid.` }
                );
            });

            t.test('should fail if the semaphore does not exist', async () => {
                const key = Math.random().toString();

                await assert.rejects(
                    pettyCache.semaphore.releaseLock(key, 10),
                    { message: `Semaphore ${key} doesn't exist.` }
                );
            });
        });

        t.test('PettyCache.semaphore.releaseLocks', { concurrency: true }, async (t) => {
            t.test('should release a lock in every semaphore', async () => {
                const keys = [Math.random().toString(), Math.random().toString()];

                await pettyCache.semaphore.retrieveOrCreate(keys[0]);
                await pettyCache.semaphore.retrieveOrCreate(keys[1]);

                const indexes = await pettyCache.semaphore.acquireLocks(keys);

                await assert.rejects(pettyCache.semaphore.acquireLocks(keys));

                await pettyCache.semaphore.releaseLocks(keys, indexes);

                assert.deepEqual(await pettyCache.semaphore.acquireLocks(keys), [0, 0]);
            });

            t.test('should fail if a semaphore does not exist', async () => {
                const key = Math.random().toString();

                await assert.rejects(
                    pettyCache.semaphore.releaseLocks([key], [0]),
                    { message: `Semaphore ${key} doesn't exist.` }
                );
            });

            t.test('should release every other lock before it rejects', async () => {
                const keys = [Math.random().toString(), Math.random().toString()];
                const missing = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(keys[0]);
                await pettyCache.semaphore.retrieveOrCreate(keys[1]);

                const indexes = await pettyCache.semaphore.acquireLocks(keys);
                const start = Date.now();

                await pettyCache.mutex.lock(`lock:${keys[0]}`, { ttl: 500 });

                await assert.rejects(
                    pettyCache.semaphore.releaseLocks([keys[0], missing, keys[1]], [indexes[0], 0, indexes[1]]),
                    { message: `Semaphore ${missing} doesn't exist.` }
                );

                assert(Date.now() - start >= 400);

                for (const key of keys) {
                    assert.deepEqual(await pettyCache.semaphore.retrieveOrCreate(key), [{ status: 'available' }]);
                }
            });

            t.test('should reject with the first failure in the order of the keys', async () => {
                const key = Math.random().toString();
                const missing = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key);
                await pettyCache.mutex.lock(`lock:${key}`, { ttl: 500 });

                await assert.rejects(
                    pettyCache.semaphore.releaseLocks([key, missing], [5, 0]),
                    { message: `Index 5 for semaphore ${key} is invalid.` }
                );
            });
        });

        t.test('PettyCache.semaphore.reset', { concurrency: true }, async (t) => {
            t.test('should wait while another operation holds the semaphore', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key);

                assert.equal(await pettyCache.semaphore.acquireLock(key), 0);

                const start = Date.now();

                await pettyCache.mutex.lock(`lock:${key}`, { ttl: 500 });

                assert.deepEqual(await pettyCache.semaphore.reset(key), [{ status: 'available' }]);
                assert(Date.now() - start >= 400);
            });

            t.test('should reset all locks', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key, { size: 2 });

                assert.equal(await pettyCache.semaphore.acquireLock(key), 0);
                assert.equal(await pettyCache.semaphore.acquireLock(key), 1);

                await assert.rejects(pettyCache.semaphore.acquireLock(key));

                await pettyCache.semaphore.reset(key);

                assert.equal(await pettyCache.semaphore.acquireLock(key), 0);
            });

            t.test('should fail if the semaphore does not exist', async () => {
                const key = Math.random().toString();

                await assert.rejects(
                    pettyCache.semaphore.reset(key),
                    { message: `Semaphore ${key} doesn't exist.` }
                );
            });
        });

        t.test('PettyCache.semaphore.retrieveOrCreate', { concurrency: true }, async (t) => {
            t.test('should create a new semaphore', async () => {
                const key = Math.random().toString();

                const semaphore = await pettyCache.semaphore.retrieveOrCreate(key, { size: 100 });

                assert(semaphore);
                assert.equal(semaphore.length, 100);
                assert(semaphore.every(s => s.status === 'available'));

                const retrieved = await pettyCache.semaphore.retrieveOrCreate(key);

                assert(retrieved);
                assert.equal(retrieved.length, 100);
                assert(retrieved.every(s => s.status === 'available'));
            });

            t.test('should have a min size of 1', async () => {
                const key = Math.random().toString();

                const semaphore = await pettyCache.semaphore.retrieveOrCreate(key, { size: 0 });

                assert(semaphore);
                assert.equal(semaphore.length, 1);
                assert(semaphore.every(s => s.status === 'available'));

                const retrieved = await pettyCache.semaphore.retrieveOrCreate(key);

                assert(retrieved);
                assert.equal(retrieved.length, 1);
                assert(retrieved.every(s => s.status === 'available'));
            });

            t.test('should reject a size that is not a whole number without creating the semaphore', async () => {
                const key = Math.random().toString();

                await assert.rejects(
                    pettyCache.semaphore.retrieveOrCreate(key, { size: 2.5 }),
                    { message: 'Invalid array length', name: 'RangeError' }
                );

                assert.equal(await redisClient.exists(`lock:${key}`), 0);

                await assert.rejects(
                    pettyCache.semaphore.retrieveOrCreate(key, { size: async () => NaN }),
                    { message: 'Invalid array length', name: 'RangeError' }
                );

                assert.equal(await redisClient.exists(`lock:${key}`), 0);
                assert.equal(await redisClient.get(key), null);
                assert.equal((await pettyCache.semaphore.retrieveOrCreate(key, { size: 2 })).length, 2);
            });

            t.test('should retrieve an existing semaphore regardless of the specified size', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key);

                const semaphore = await pettyCache.semaphore.retrieveOrCreate(key, { size: 100 });

                assert(semaphore);
                assert.equal(semaphore.length, 1);
                assert(semaphore.every(s => s.status === 'available'));
            });

            t.test('should retrieve an existing semaphore without waiting for its mutex', async () => {
                const key = Math.random().toString();

                await pettyCache.semaphore.retrieveOrCreate(key, { size: 2 });

                const lock = await pettyCache.mutex.lock(`lock:${key}`, { ttl: 3000 });
                const start = Date.now();

                assert.equal((await pettyCache.semaphore.retrieveOrCreate(key)).length, 2);
                assert(Date.now() - start < 1000);

                await lock[Symbol.asyncDispose]();
            });

            t.test('should run the size function once when callers create a semaphore at the same time', async () => {
                const key = Math.random().toString();
                let calls = 0;

                const size = async () => {
                    calls++;
                    await timers.setTimeout(200);

                    return 2;
                };

                const pools = await Promise.all(Array.from({ length: 5 }, () => pettyCache.semaphore.retrieveOrCreate(key, { size })));

                assert.equal(calls, 1);
                pools.forEach(pool => assert.equal(pool.length, 2));
            });

            t.test('should keep a semaphore another caller created while its size function ran', async () => {
                const key = Math.random().toString();
                const theirs = [{ status: 'acquired', ttl: Date.now() + 10000 }, { status: 'available' }];

                const pool = await pettyCache.semaphore.retrieveOrCreate(key, {
                    size: async () => {
                        // Another caller creates the pool, as if this caller's mutex had expired
                        await redisClient.set(key, JSON.stringify(theirs));

                        return 5;
                    }
                });

                assert.deepEqual(pool, theirs);
                assert.deepEqual(JSON.parse(await redisClient.get(key)), theirs);
            });
        });

        t.test('PettyCache.semaphore.reset should resolve with the reset pool, keeping expansions', async () => {
            const key = Math.random().toString();

            const semaphore = await pettyCache.semaphore.retrieveOrCreate(key, { size: 2 });

            assert.strictEqual(semaphore.length, 2);
            assert.ok(semaphore.every(s => s.status === 'available'));

            const index = await pettyCache.semaphore.acquireLock(key);

            assert.strictEqual(index, 0);

            await pettyCache.semaphore.releaseLock(key, index);
            await pettyCache.semaphore.consumeLock(key, index);
            await pettyCache.semaphore.expand(key, 3);

            const pool = await pettyCache.semaphore.reset(key);

            assert.strictEqual(pool.length, 3);
            assert.ok(pool.every(s => s.status === 'available'));
        });

        t.test('PettyCache.semaphore.retrieveOrCreate should allow options.size to be an async function', async () => {
            const key = Math.random().toString();

            const semaphore = await pettyCache.semaphore.retrieveOrCreate(key, { size: async () => 3 });

            assert.strictEqual(semaphore.length, 3);
        });

        t.test('PettyCache.semaphore.acquireLock should retry until a slot becomes available', async () => {
            const key = Math.random().toString();

            await pettyCache.semaphore.retrieveOrCreate(key, { size: 1 });

            // Acquire the pool's only slot with a short TTL
            const index = await pettyCache.semaphore.acquireLock(key, { ttl: 500 });

            assert.strictEqual(index, 0);

            // Retries until the first lock's TTL expires and its slot can be reclaimed
            const retriedIndex = await pettyCache.semaphore.acquireLock(key, { retry: { interval: 200, times: 10 } });

            assert.strictEqual(retriedIndex, 0);
        });
    });

    t.test('PettyCache.set', { concurrency: true }, async (t) => {
        t.test('PettyCache.set should set a value', async () => {
            const key = Math.random().toString();

            await pettyCache.set(key, 'hello world');

            assert.equal(await pettyCache.get(key), 'hello world');

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            assert.equal(await pettyCache.get(key), 'hello world');
        });

        t.test('PettyCache.set should set a value with the specified TTL option', async () => {
            const key = Math.random().toString();

            await pettyCache.set(key, 'hello world', { ttl: 6000 });

            assert.equal(await pettyCache.get(key), 'hello world');

            // Wait for Redis cache to expire
            await timers.setTimeout(6001);

            assert.equal(await pettyCache.get(key), null);
        });

        t.test('PettyCache.set should set a value with the specified TTL option using max and min', async () => {
            const key = Math.random().toString();

            await pettyCache.set(key, 'hello world', { ttl: { max: 7000, min: 6000 } });

            assert.strictEqual(await pettyCache.get(key), 'hello world');

            // Get again before cache expires
            await timers.setTimeout(1000);

            assert.strictEqual(await pettyCache.get(key), 'hello world');

            // Wait for Redis cache to expire
            await timers.setTimeout(6001);

            assert.strictEqual(await pettyCache.get(key), null);
        });

        t.test('PettyCache.set should set a value with the specified TTL option using min only', async () => {
            const key = Math.random().toString();

            await pettyCache.set(key, 'hello world', { ttl: { min: 6000 } });

            assert.strictEqual(await pettyCache.get(key), 'hello world');
        });

        t.test('PettyCache.set should set a value with the specified TTL option using max only', async () => {
            const key = Math.random().toString();

            await pettyCache.set(key, 'hello world', { ttl: { max: 10000 } });

            assert.strictEqual(await pettyCache.get(key), 'hello world');
        });

        t.test('PettyCache.set(key, \'\')', async () => {
            const key = Math.random().toString();

            await pettyCache.set(key, '', { ttl: 7000 });

            assert.strictEqual(await pettyCache.get(key), '');

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            assert.strictEqual(await pettyCache.get(key), '');

            // Wait for memory cache and Redis cache to expire
            await timers.setTimeout(5001);

            assert.strictEqual(await pettyCache.get(key), null);
        });

        t.test('PettyCache.set(key, 0)', async () => {
            const key = Math.random().toString();

            await pettyCache.set(key, 0, { ttl: 7000 });

            assert.strictEqual(await pettyCache.get(key), 0);

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            assert.strictEqual(await pettyCache.get(key), 0);

            // Wait for memory cache and Redis cache to expire
            await timers.setTimeout(5001);

            assert.strictEqual(await pettyCache.get(key), null);
        });

        t.test('PettyCache.set(key, false)', async () => {
            const key = Math.random().toString();

            await pettyCache.set(key, false, { ttl: 7000 });

            assert.strictEqual(await pettyCache.get(key), false);

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            assert.strictEqual(await pettyCache.get(key), false);

            // Wait for memory cache and Redis cache to expire
            await timers.setTimeout(5001);

            assert.strictEqual(await pettyCache.get(key), null);
        });

        t.test('PettyCache.set(key, NaN)', async () => {
            const key = Math.random().toString();

            await pettyCache.set(key, NaN, { ttl: 7000 });

            const value = await pettyCache.get(key);

            assert(typeof value === 'number' && isNaN(value));

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            const fromRedis = await pettyCache.get(key);

            assert(typeof fromRedis === 'number' && isNaN(fromRedis));

            // Wait for memory cache and Redis cache to expire
            await timers.setTimeout(5001);

            assert.strictEqual(await pettyCache.get(key), null);
        });

        t.test('PettyCache.set(key, null)', async () => {
            const key = Math.random().toString();

            await pettyCache.set(key, null, { ttl: 7000 });

            assert.strictEqual(await pettyCache.get(key), null);

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            assert.strictEqual(await pettyCache.get(key), null);

            // Wait for memory cache and Redis cache to expire
            await timers.setTimeout(5001);

            assert.strictEqual(await pettyCache.get(key), null);
        });

        t.test('PettyCache.set(key, undefined)', async () => {
            const key = Math.random().toString();

            await pettyCache.set(key, undefined, { ttl: 7000 });

            assert.strictEqual(await pettyCache.get(key), undefined);

            // Wait for memory cache to expire
            await timers.setTimeout(5001);

            assert.strictEqual(await pettyCache.get(key), undefined);

            // Wait for memory cache and Redis cache to expire
            await timers.setTimeout(5001);

            assert.strictEqual(await pettyCache.get(key), null);
        });
    });

    t.test('redisClient', { concurrency: true }, async (t) => {
        t.test('redisClient.mGet(falsy keys)', async () => {
            const key1 = Math.random().toString();
            const key2 = Math.random().toString();
            const key3 = Math.random().toString();
            const key4 = Math.random().toString();
            const key5 = Math.random().toString();
            const key6 = Math.random().toString();
            const values = {};

            values[key1] = '';
            values[key2] = 0;
            values[key3] = false;
            values[key4] = NaN;
            values[key5] = null;
            values[key6] = undefined;

            await Promise.all(Object.keys(values).map(key => redisClient.pSetEx(key, 100, PettyCache.stringify(values[key]))));

            const keys = Object.keys(values);

            // Add an additional key to check handling of missing keys
            keys.push(Math.random().toString());

            const data = await redisClient.mGet(keys);

            assert.strictEqual(data.length, 7);
            assert.strictEqual(data[0], '""');
            assert.strictEqual(PettyCache.parse(data[0]), '');
            assert.strictEqual(data[1], '0');
            assert.strictEqual(PettyCache.parse(data[1]), 0);
            assert.strictEqual(data[2], 'false');
            assert.strictEqual(PettyCache.parse(data[2]), false);
            assert.strictEqual(data[3], '"__NaN"');
            assert.strictEqual(typeof PettyCache.parse(data[3]), 'number');
            assert(isNaN(PettyCache.parse(data[3])));
            assert.strictEqual(data[4], '"__null"');
            assert.strictEqual(PettyCache.parse(data[4]), null);
            assert.strictEqual(data[5], '"__undefined"');
            assert.strictEqual(PettyCache.parse(data[5]), undefined);
            assert.strictEqual(data[6], null);
        });

        t.test('redisClient.pSetEx(key, \'\')', async () => {
            const key = Math.random().toString();

            await redisClient.pSetEx(key, 100, PettyCache.stringify(''));

            const data = await redisClient.get(key);

            assert.strictEqual(data, '""');
            assert.strictEqual(PettyCache.parse(data), '');

            // Wait for Redis cache to expire
            await timers.setTimeout(101);

            assert.strictEqual(await redisClient.get(key), null);
        });

        t.test('redisClient.pSetEx(key, 0)', async () => {
            const key = Math.random().toString();

            await redisClient.pSetEx(key, 100, PettyCache.stringify(0));

            const data = await redisClient.get(key);

            assert.strictEqual(data, '0');
            assert.strictEqual(PettyCache.parse(data), 0);

            // Wait for Redis cache to expire
            await timers.setTimeout(101);

            assert.strictEqual(await redisClient.get(key), null);
        });

        t.test('redisClient.pSetEx(key, false)', async () => {
            const key = Math.random().toString();

            await redisClient.pSetEx(key, 100, PettyCache.stringify(false));

            const data = await redisClient.get(key);

            assert.strictEqual(data, 'false');
            assert.strictEqual(PettyCache.parse(data), false);

            // Wait for Redis cache to expire
            await timers.setTimeout(101);

            assert.strictEqual(await redisClient.get(key), null);
        });

        t.test('redisClient.pSetEx(key, NaN)', async () => {
            const key = Math.random().toString();

            await redisClient.pSetEx(key, 100, PettyCache.stringify(NaN));

            const data = await redisClient.get(key);

            assert.strictEqual(data, '"__NaN"');
            assert(isNaN(PettyCache.parse(data)));

            // Wait for Redis cache to expire
            await timers.setTimeout(101);

            assert.strictEqual(await redisClient.get(key), null);
        });

        t.test('redisClient.pSetEx(key, null)', async () => {
            const key = Math.random().toString();

            await redisClient.pSetEx(key, 100, PettyCache.stringify(null));

            const data = await redisClient.get(key);

            assert.strictEqual(data, '"__null"');
            assert.strictEqual(PettyCache.parse(data), null);

            // Wait for Redis cache to expire
            await timers.setTimeout(101);

            assert.strictEqual(await redisClient.get(key), null);
        });

        t.test('redisClient.pSetEx(key, undefined)', async () => {
            const key = Math.random().toString();

            await redisClient.pSetEx(key, 100, PettyCache.stringify(undefined));

            const data = await redisClient.get(key);

            assert.strictEqual(data, '"__undefined"');
            assert.strictEqual(PettyCache.parse(data), undefined);

            // Wait for Redis cache to expire
            await timers.setTimeout(101);

            assert.strictEqual(await redisClient.get(key), null);
        });
    });
});

// Runs after the other tests, so its 500 GETs on the shared connection can't delay a test that holds a 1 second mutex
test('Benchmark', async (t) => {
    const emojis = require('./emojis.json');

    t.test('PettyCache should be faster than node-redis', async () => {
        const pettyCacheKey = Math.random().toString();
        const redisKey = Math.random().toString();
        const redisStart = Date.now();

        await redisClient.pSetEx(redisKey, 30000, JSON.stringify(emojis));

        await Promise.all(Array.from({ length: 500 }, () => redisClient.get(redisKey).then(data => JSON.parse(data))));

        const redisEnd = Date.now();
        const pettyCacheStart = Date.now();

        await pettyCache.set(pettyCacheKey, emojis);
        await Promise.all(Array.from({ length: 500 }, () => pettyCache.get(pettyCacheKey)));

        const pettyCacheEnd = Date.now();

        assert(pettyCacheEnd - pettyCacheStart < redisEnd - redisStart);
    });
});

test('PettyCache.fetch should return error if Redis GET fails', async () => {
    const stubClient = redis.createClient();
    const originalGet = stubClient.get.bind(stubClient);

    stubClient.get = () => Promise.reject(new Error('Redis GET error'));

    const pettyCache = new PettyCache(stubClient);

    await assert.rejects(
        pettyCache.fetch(Math.random().toString(), async () => 'value'),
        { message: 'Redis GET error' }
    );

    stubClient.get = originalGet;
});

test('PettyCache.get should return error if Redis GET fails', async () => {
    const stubClient = redis.createClient();
    const originalGet = stubClient.get.bind(stubClient);

    stubClient.get = () => Promise.reject(new Error('Redis GET error'));

    const pettyCache = new PettyCache(stubClient);

    await assert.rejects(
        pettyCache.get(Math.random().toString()),
        { message: 'Redis GET error' }
    );

    stubClient.get = originalGet;
});

test('PettyCache.bulkFetch should return error if Redis MGET fails', async () => {
    const stubClient = redis.createClient();
    const originalMGet = stubClient.mGet.bind(stubClient);

    stubClient.mGet = () => Promise.reject(new Error('Redis MGET error'));

    const pettyCache = new PettyCache(stubClient);

    await assert.rejects(
        pettyCache.bulkFetch([Math.random().toString()], async () => ({})),
        { message: 'Redis MGET error' }
    );

    stubClient.mGet = originalMGet;
});

test('PettyCache.bulkGet should return error if Redis MGET fails', async () => {
    const stubClient = redis.createClient();
    const originalMGet = stubClient.mGet.bind(stubClient);

    stubClient.mGet = () => Promise.reject(new Error('Redis MGET error'));

    const pettyCache = new PettyCache(stubClient);

    await assert.rejects(
        pettyCache.bulkGet([Math.random().toString()]),
        { message: 'Redis MGET error' }
    );

    stubClient.mGet = originalMGet;
});

test('PettyCache.bulkSet should return error if Redis PSETEX fails', async () => {
    const stubClient = redis.createClient();
    const originalPSetEx = stubClient.pSetEx.bind(stubClient);

    stubClient.pSetEx = () => Promise.reject(new Error('Redis PSETEX error'));

    const pettyCache = new PettyCache(stubClient);
    const values = {};
    values[Math.random().toString()] = 'value';

    await assert.rejects(
        pettyCache.bulkSet(values),
        { message: 'Redis PSETEX error' }
    );

    stubClient.pSetEx = originalPSetEx;
});

test('PettyCache.bulkFetch should return error if bulkSet fails', async () => {
    const stubClient = redis.createClient();
    const originalPSetEx = stubClient.pSetEx.bind(stubClient);

    stubClient.pSetEx = () => Promise.reject(new Error('Redis PSETEX error'));

    const pettyCache = new PettyCache(stubClient);
    const key = Math.random().toString();

    await assert.rejects(
        pettyCache.bulkFetch([key], async (keys) => {
            const data = {};
            data[keys[0]] = 'value';
            return data;
        }),
        { message: 'Redis PSETEX error' }
    );

    stubClient.pSetEx = originalPSetEx;
});

test('PettyCache.mutex.lock should return error if Redis SET fails', async () => {
    const stubClient = redis.createClient();
    const originalSet = stubClient.set.bind(stubClient);

    stubClient.set = () => Promise.reject(new Error('Redis SET error'));

    const pettyCache = new PettyCache(stubClient);

    await assert.rejects(
        pettyCache.mutex.lock(Math.random().toString()),
        { message: 'Redis SET error' }
    );

    stubClient.set = originalSet;
});

test('PettyCache.del should return error if Redis DEL fails', async () => {
    const stubClient = redis.createClient();
    const originalDel = stubClient.del.bind(stubClient);

    stubClient.del = () => Promise.reject(new Error('Redis DEL error'));

    const pettyCache = new PettyCache(stubClient);

    await assert.rejects(
        pettyCache.del(Math.random().toString()),
        { message: 'Redis DEL error' }
    );

    stubClient.del = originalDel;
});

test('PettyCache.mutex.unlock should return error if Redis DEL fails', async () => {
    const stubClient = redis.createClient();
    const originalDel = stubClient.del.bind(stubClient);

    stubClient.del = () => Promise.reject(new Error('Redis DEL error'));

    const pettyCache = new PettyCache(stubClient);

    await assert.rejects(
        pettyCache.mutex.unlock(Math.random().toString()),
        { message: 'Redis DEL error' }
    );

    stubClient.del = originalDel;
});

test('PettyCache.mutex.lock handle should ignore Redis EVAL errors', async () => {
    const stubClient = redis.createClient();
    const originalEval = stubClient.eval.bind(stubClient);

    stubClient.eval = () => Promise.reject(new Error('Redis EVAL error'));

    const pettyCache = new PettyCache(stubClient);
    const lock = await pettyCache.mutex.lock(Math.random().toString());

    await assert.doesNotReject(lock[Symbol.asyncDispose]());

    // The await using block's own error comes through, not wrapped in a SuppressedError
    await assert.rejects(async () => {
        await using lock = await pettyCache.mutex.lock(Math.random().toString());

        throw new Error('Work failed');
    }, { message: 'Work failed', name: 'Error' });

    stubClient.eval = originalEval;
});

test('PettyCache.patch should return error if Redis GET fails', async () => {
    const stubClient = redis.createClient();
    const originalGet = stubClient.get.bind(stubClient);

    stubClient.get = () => Promise.reject(new Error('Redis GET error'));

    const pettyCache = new PettyCache(stubClient);

    await assert.rejects(
        pettyCache.patch(Math.random().toString(), { a: 1 }),
        { message: 'Redis GET error' }
    );

    stubClient.get = originalGet;
});

test('PettyCache.mutex.lock should return error if Redis SET returns unexpected response', async () => {
    const stubClient = redis.createClient();
    const originalSet = stubClient.set.bind(stubClient);

    stubClient.set = () => Promise.resolve('UNEXPECTED');

    const pettyCache = new PettyCache(stubClient);

    await assert.rejects(
        pettyCache.mutex.lock(Math.random().toString()),
        { message: 'UNEXPECTED' }
    );

    stubClient.set = originalSet;
});

test('PettyCache.semaphore.retrieveOrCreate should return error if Redis GET fails', async () => {
    const stubClient = redis.createClient();
    const originalGet = stubClient.get.bind(stubClient);

    stubClient.get = () => Promise.reject(new Error('Redis GET error'));

    const pettyCache = new PettyCache(stubClient);

    await assert.rejects(
        pettyCache.semaphore.retrieveOrCreate(Math.random().toString()),
        { message: 'Redis GET error' }
    );

    stubClient.get = originalGet;
});

test('PettyCache.semaphore.acquireLock should return error if Redis EVAL fails', async () => {
    const stubClient = redis.createClient();
    const originalEval = stubClient.eval.bind(stubClient);

    stubClient.eval = () => Promise.reject(new Error('Redis EVAL error'));

    const pettyCache = new PettyCache(stubClient);

    await assert.rejects(
        pettyCache.semaphore.acquireLock(Math.random().toString()),
        { message: 'Redis EVAL error' }
    );

    stubClient.eval = originalEval;
});

test('PettyCache.semaphore.consumeLock should return error if Redis EVAL fails', async () => {
    const stubClient = redis.createClient();
    const originalEval = stubClient.eval.bind(stubClient);

    stubClient.eval = () => Promise.reject(new Error('Redis EVAL error'));

    const pettyCache = new PettyCache(stubClient);

    await assert.rejects(
        pettyCache.semaphore.consumeLock(Math.random().toString(), 0),
        { message: 'Redis EVAL error' }
    );

    stubClient.eval = originalEval;
});

test('PettyCache.semaphore.expand should return error if Redis EVAL fails', async () => {
    const stubClient = redis.createClient();
    const originalEval = stubClient.eval.bind(stubClient);

    stubClient.eval = () => Promise.reject(new Error('Redis EVAL error'));

    const pettyCache = new PettyCache(stubClient);

    await assert.rejects(
        pettyCache.semaphore.expand(Math.random().toString(), 10),
        { message: 'Redis EVAL error' }
    );

    stubClient.eval = originalEval;
});

test('PettyCache.semaphore.releaseLock should return error if Redis EVAL fails', async () => {
    const stubClient = redis.createClient();
    const originalEval = stubClient.eval.bind(stubClient);

    stubClient.eval = () => Promise.reject(new Error('Redis EVAL error'));

    const pettyCache = new PettyCache(stubClient);

    await assert.rejects(
        pettyCache.semaphore.releaseLock(Math.random().toString(), 0),
        { message: 'Redis EVAL error' }
    );

    stubClient.eval = originalEval;
});

test('PettyCache.semaphore.reset should return error if Redis EVAL fails', async () => {
    const stubClient = redis.createClient();
    const originalEval = stubClient.eval.bind(stubClient);

    stubClient.eval = () => Promise.reject(new Error('Redis EVAL error'));

    const pettyCache = new PettyCache(stubClient);

    await assert.rejects(
        pettyCache.semaphore.reset(Math.random().toString()),
        { message: 'Redis EVAL error' }
    );

    stubClient.eval = originalEval;
});

test('PettyCache.semaphore.retrieveOrCreate should return error if Redis SET fails', async () => {
    const stubClient = redis.createClient();
    const originalSet = stubClient.set.bind(stubClient);

    stubClient.set = (...args) => {
        // Let the mutex's SET (the one with a TTL) through
        if (args[2] && args[2].PX) {
            return originalSet(...args);
        }

        return Promise.reject(new Error('Redis SET error'));
    };

    const pettyCache = new PettyCache(stubClient);

    await assert.rejects(
        pettyCache.semaphore.retrieveOrCreate(Math.random().toString()),
        { message: 'Redis SET error' }
    );

    stubClient.set = originalSet;
});

test('PettyCache.semaphore.retrieveOrCreate should return error if mutex lock fails', async () => {
    const stubClient = redis.createClient();
    const stubCache = new PettyCache(stubClient);

    stubCache.mutex.lock = () => Promise.reject(new Error('mutex lock error'));

    await assert.rejects(
        stubCache.semaphore.retrieveOrCreate(Math.random().toString()),
        { message: 'mutex lock error' }
    );
});

test('PettyCache.semaphore.retrieveOrCreate should return error if size function fails', async () => {
    await assert.rejects(
        pettyCache.semaphore.retrieveOrCreate(Math.random().toString(), { size: async () => { throw new Error('size error'); } }),
        { message: 'size error' }
    );
});

test('PettyCache.fetch should return error if inner Redis GET fails (double-checked lock)', async () => {
    const stubClient = redis.createClient();
    const originalGet = stubClient.get.bind(stubClient);
    let getCallCount = 0;

    stubClient.get = () => {
        getCallCount++;

        if (getCallCount === 1) {
            return Promise.resolve(null);
        }

        stubClient.get = originalGet;
        return Promise.reject(new Error('Redis GET error'));
    };

    const pettyCache = new PettyCache(stubClient);

    await assert.rejects(
        pettyCache.fetch(Math.random().toString(), async () => 'value'),
        { message: 'Redis GET error' }
    );

    stubClient.get = originalGet;
});

test('PettyCache.fetch should return cached value from inner Redis GET (double-checked lock)', async () => {
    const stubClient = redis.createClient();
    const originalGet = stubClient.get.bind(stubClient);
    let getCallCount = 0;

    stubClient.get = () => {
        getCallCount++;

        if (getCallCount === 1) {
            return Promise.resolve(null);
        }

        stubClient.get = originalGet;
        return Promise.resolve(JSON.stringify('cached-value'));
    };

    const pettyCache = new PettyCache(stubClient);

    const value = await pettyCache.fetch(Math.random().toString(), async () => 'should-not-be-used');

    assert.strictEqual(value, 'cached-value');

    stubClient.get = originalGet;
});

test('PettyCache.fetch should return cached value from inner memory cache (double-checked lock)', async () => {
    const stubClient = redis.createClient();
    const originalGet = stubClient.get.bind(stubClient);
    const key = Math.random().toString();
    let stubCache;

    stubClient.get = () => {
        stubClient.get = originalGet;

        // Populate memory cache synchronously via set before returning
        stubCache.set(key, 'cached-value').catch(() => {});

        return Promise.resolve(null);
    };

    stubCache = new PettyCache(stubClient);

    const value = await stubCache.fetch(key, async () => 'should-not-be-used');

    assert.strictEqual(value, 'cached-value');

    stubClient.get = originalGet;
});

test('PettyCache.get should return cached value from double-checked lock', async () => {
    const key = Math.random().toString();

    // Put value directly in Redis (not memory cache)
    await redisClient.pSetEx(key, 10000, JSON.stringify('test-value'));

    // Two concurrent gets - second should hit memory cache inside lock
    const values = await Promise.all([pettyCache.get(key), pettyCache.get(key)]);

    assert.strictEqual(values[0], 'test-value');
    assert.strictEqual(values[1], 'test-value');
});

test('PettyCache.set should return error if Redis PSETEX fails', async () => {
    const stubClient = redis.createClient();
    const originalPSetEx = stubClient.pSetEx.bind(stubClient);

    stubClient.pSetEx = () => {
        stubClient.pSetEx = originalPSetEx;
        return Promise.reject(new Error('Redis PSETEX error'));
    };

    const pettyCache = new PettyCache(stubClient);

    await assert.rejects(
        pettyCache.set(Math.random().toString(), 'value'),
        { message: 'Redis PSETEX error' }
    );

    stubClient.pSetEx = originalPSetEx;
});

test('PettyCache.patch should return error if Redis PSETEX fails', async () => {
    const stubClient = redis.createClient();
    const originalPSetEx = stubClient.pSetEx.bind(stubClient);
    const key = Math.random().toString();

    const pettyCache = new PettyCache(stubClient);

    // First set a value so patch has something to patch
    await pettyCache.set(key, { a: 1 });

    // Now stub pSetEx to fail on the next call (patch's inner set)
    stubClient.pSetEx = () => {
        stubClient.pSetEx = originalPSetEx;
        return Promise.reject(new Error('Redis PSETEX error'));
    };

    await assert.rejects(
        pettyCache.patch(key, { b: 2 }),
        { message: 'Redis PSETEX error' }
    );

    stubClient.pSetEx = originalPSetEx;
});

test('PettyCache.fetch should lock around Redis', async () => {
    const infoBefore = await redisClient.info('commandstats');

    const lineBefore = infoBefore.split('\n').find(i => i.startsWith('cmdstat_get:'));
    const tokenBefore = lineBefore.split(/:|,/).find(i => i.startsWith('calls='));
    const callsBefore = parseInt(tokenBefore.split('=')[1]);

    const key = Math.random().toString();
    let numberOfFuncCalls = 0;

    const func = async () => {
        await timers.setTimeout(100);
        return ++numberOfFuncCalls;
    };

    const results = await Promise.all(Array.from({ length: 10 }, () => pettyCache.fetch(key, func)));

    results.forEach(data => assert.equal(data, 1));

    const infoAfter = await redisClient.info('commandstats');

    const lineAfter = infoAfter.split('\n').find(i => i.startsWith('cmdstat_get:'));
    const tokenAfter = lineAfter.split(/:|,/).find(i => i.startsWith('calls='));
    const callsAfter = parseInt(tokenAfter.split('=')[1]);

    assert.strictEqual(callsBefore + 2, callsAfter);
});

test('PettyCache.close should stop refresh intervals and close the client', async () => {
    const client = redis.createClient();
    const newPettyCache = new PettyCache(client);
    const key = Math.random().toString();

    const data = await newPettyCache.fetchAndRefresh(key, async () => 'value');

    assert.strictEqual(data, 'value');

    await newPettyCache.close();

    assert.strictEqual(client.isOpen, false);

    // Closing again is a no-op
    await newPettyCache.close();
});
