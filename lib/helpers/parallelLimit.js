'use strict';

module.exports = parallelLimit;

/*!
 * Run `fn` over every entry of `params` with at most `limit` calls in flight at
 * a time, resolving to the results in input order. Currently only used by
 * `Model.insertMany()` to bound how many documents validate concurrently.
 */

async function parallelLimit(params, fn, limit) {
  if (!(limit > 0)) {
    throw new Error('Limit must be positive');
  }

  const length = params.length;
  if (length === 0) {
    return [];
  }

  const results = new Array(length);
  // Fast path: there's nothing to bound, so kick everything off and wait once
  // instead of running the worker pool below.
  if (limit >= length) {
    for (let i = 0; i < length; ++i) {
      try {
        results[i] = fn(params[i], i);
      } catch (err) {
        // Stop launching, but still hand the calls already in flight to
        // `Promise.all()` so a later rejection from one of them is handled.
        results[i] = Promise.reject(err);
        results.length = i + 1;
        break;
      }
    }
    return Promise.all(results);
  }

  // Use one promise for the pool. Returning the next task from each then()
  // keeps a chain of pending promises until the worker runs out of tasks.
  return new Promise((resolve, reject) => {
    let nextIndex = 0;
    let active = 0;
    let failure;

    function worker() {
      const index = nextIndex++;
      try {
        Promise.resolve(fn(params[index], index)).then(val => {
          results[index] = val;
          done();
        }, onError);
      } catch (err) {
        onError(err);
      }
    }

    function onError(reason) {
      // A rejection can be null or undefined. Keep the first one.
      failure ??= { reason };
      done();
    }

    function done() {
      if (!failure && nextIndex < length) {
        worker();
      } else if (--active === 0) {
        if (failure) {
          reject(failure.reason);
        } else {
          resolve(results);
        }
      }
    }

    for (let i = 0; i < limit && !failure; ++i) {
      ++active;
      worker();
    }
  });
}
