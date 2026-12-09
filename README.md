# hp-svc-facs-store

Holepunch storage facility for `bfx-svc-boot-js` workers. It opens one [Corestore](https://github.com/holepunchto/corestore) on disk and gives the worker Hypercores, Hyperbees and Autobases backed by it.

## Install

```sh
npm install @tetherto/hp-svc-facs-store
```

## Usage

Register the facility in the worker's `init()` and use it after the facilities have started. The sample shows only the parts of a worker class that use the facility:

```js
const WrkBase = require('@bitfinex/bfx-wrk-base')
const async = require('async')

class MyWorker extends WrkBase {
  init () {
    super.init()

    this.setInitFacs([
      ['fac', '@tetherto/hp-svc-facs-store', 's0', 's0', { storeDir: `store/${this.ctx.rack}` }, 0]
    ])
  }

  _start (cb) {
    async.series([
      next => { super._start(next) },
      async () => {
        const bee = this.store_s0.getBee({ name: 'settings' }, { keyEncoding: 'utf-8', valueEncoding: 'json' })
        await bee.ready()
        await bee.put('startedAt', Date.now())
      }
    ], cb)
  }
}
```

Workers built on `tether-wrk-base` already register it as `store_s0`. A worker that needs a second store registers the facility again under another label and `storeDir`, for example `s1`.

### Facility options

Passed as the options object in `setInitFacs`. The facility has no config file.

| Option | Required | Description |
|---|---|---|
| `storeDir` | yes | Directory of the Corestore. Without it the facility fails to start with `ERR_FACS_STORE_STORAGE_PATH_INVALID`. |
| `storeOpts` | no | Extra options passed to the `Corestore` constructor, such as `globalCache`. |
| `storePrimaryKey` | no | Corestore primary key as a hex string. Corestore accepts it only together with `storeOpts.unsafe: true`. |

## Methods

| Method | Description |
|---|---|
| `getCore(opts)` | Returns a Hypercore from the store. `opts` is passed to `corestore.get`, for example `{ name: 'main' }` or `{ key }`. |
| `getBee(opts, beeOpts)` | Returns a Hyperbee on the core selected by `opts`. `beeOpts` is passed to the `Hyperbee` constructor. |
| `getBase(baseOpts, bootstrapKey)` | Returns an Autobase on a session of the store. `baseOpts` is passed to the `Autobase` constructor (`open`, `apply`, `valueEncoding` and so on). Pass `bootstrapKey` to join an existing base, leave it out to open the store's own base. |
| `clearBeeCache(bee, clearKey, maxSize)` | Clears Hyperbee blocks that the current tree no longer links to. See below. |
| `unlink(key)` | Clears all blocks of the core with the given key, truncates it to length 0 and closes it. Works only for cores this store can write to. |

The returned core, bee and base are not opened yet, call `ready()` on them before use. The Corestore itself is available as `store` on the facility, for example to replicate it over a swarm connection with `this.store_s0.store.replicate(connection)`. It is closed when the facility stops.

### clearBeeCache

Each call clears the block range planned by the previous call and plans the next range, up to one version behind the current one. The first call for a `clearKey` only plans a range and clears nothing. The checkpoint is stored in the user data of the bee's core under `clearKey`. `maxSize` limits how many blocks are planned for the next call.

## Binary helpers

`@tetherto/hp-svc-facs-store/utils` exports `convToBin(val, type)` and `convFromBin(buf, type)`, which convert a value to a Buffer and back. `type` is `string`, `number` or `bigint`. A number must be a non-negative integer below 2^48 and is written as 6 big-endian bytes. A bigint must be non-negative and is written as big-endian bytes. Any other type throws `ERR_TYPE_NOT_SUPPORTED`.
