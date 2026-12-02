# Scenario techniques

Recipes for scenarios whose outcome depends on how the engine splits, orders or backs up data. Every recipe names the mechanism it relies on — check it in the code when the behaviour you need is close to its edge.

## The test data

`createTestData` in `bootstrapTests.js` recreates the tenant before every test — `createTestData(false, false)` in every block except `Long positive test`, which uses the larger `createTestData(true, false)`; read it there for the exact indices and documents. What scenarios rely on:

* The indices are plain (not aliased), single-shard and `dynamic: strict`; the engine aliases them on the first run (`migrateToAliases`).
* The `files` documents have predictable IDs (`FILE_<n>`), inserted in ascending order in one bulk — use them whenever a scenario needs to address a specific document. `users` get random IDs, the other indices generated ones.
* Nothing is refreshed — refresh an index (`client.indices.refresh`) before you count or search it yourself.

## Controlling bulks

Workers page the existing documents of the main index through a point in time sorted by `_shard_doc`, and the page size is the engine's bulk size (`optimizations.getBulkSize`, used by es-odm `search` for an explicit PIT).

* To put two documents into different bulks, set `maxBulkSize` on the index in the fixture's `indices.js` — the index maximum wins over the configured minimum (`options:limits:bulk` in `config/config.json`; the `maxBulkSizeBelowMinimum` fixture proves it):

    ```js
    FILES: { name: `files`, maxBulkSize: 10 },
    ```

    Without the setting the whole `files` index fits into one bulk.
* Assert the order before the run with `_expectFilesInDifferentBulks(first, second)` — it expects bulks of 10 and `first` paged before `second`.
* On a freshly created single-shard index the page order follows the insertion order. Assert the order the node actually sees: before the run for the first node reading the index, but after the earlier node for a node that reads an index an earlier node rewrote.
* Inside one bulk the migrations of a merged node run one after another over the whole bulk — `beforeBulk` and then `migrate` of the first migration for every document, then the second migration over the documents still in the bulk (`worker.js` `_runMigrationsOverBulk`). To make the second migration see a document, keep its `_id` unchanged in the first one; a document deleted or renamed by the first migration leaves the bulk.

## Controlling workers

* `-p <processes>:<threads>[:<concurrency>]` passed through `runScript` fixes the layout: the first number is the maximum number of migration nodes running in parallel (`Migrate.js`), the rest the workers of every node. `-p 1:1` runs one node at a time with a single worker, `-p 1:2` two worker threads with one worker each (giving only threads sets the concurrency to 1).
* Assert the layout from the output, e.g. `` expect(result.out).to.include(`Started 2 worker(s)`) `` — when several nodes run, match the full line with the node's migrations.
* `SINGLE_WORKER: true` in a migration's `INFO` forces one worker for its whole merged node and wins over `-p`; a DOCUMENTS node always runs a single worker (`process.js` `_getWorkerThreadCount`).
* With several workers each one reads a slice of the PIT (`slice: { id: workerIndex, max: workerCount }`, `worker.js` `migrateExistingDocuments`); on the single-shard test index the slices have been observed to split the documents by position. Never assume which worker gets a document — assert it with `_expectFilesInSlices`, whose argument lists, per worker in worker order, the `files` IDs that must be in that worker's slice, e.g. `` _expectFilesInSlices([[`FILE_0`], [`FILE_999`]]) ``.
* The master merges the workers' results in worker order and worker 0's result is the base (`process.js` `_mixCreatedDocuments`, `_mixDeletedDocuments`). A defect in that merge usually shows only for one arrangement — cover both by swapping which worker holds which document.
* Virtual documents (created or renamed) are written after the data pass by worker 0 alone, and only the migrations after the one that created them process them (`_migrateVirtualDocuments`). Put the migration whose effect on a virtual document you test after the migration that creates it.

## Merged nodes and ordering

* Check that the migrations you meant to merge really share a node: `_getStartedNodes(result.out)` returns the started nodes as strings such as `1.0.1:1, 1.0.1:2`; `_getNodePosition` gives a node's start position.
* The `Ordering tests` block holds the scenarios that pin down node merging and ordering — extend it rather than asserting order elsewhere.

## Stopping before any migration runs

`-s 0.0.0` makes the loader exit with `New migrations exist, but STOP argument prevents to use them` after its backup checks and restores, before any migration runs. It needs a pending migration in the fixture — with none the loader exits with `You are already up-to-date.` instead. Use it to test the loader's restore paths without a following run hiding the result (a run would lock and unlock the tenant itself).

## Interrupted runs and backups

* `runScript` runs the loader without a terminal, so a run without `-d` always takes the auto-restore branch of `loader.js`: when the tenant is marked `inProgress` it restores the latest successful backup of any kind before migrating, and stops with `Detected corrupted migration. No backup is available…` when none exists.
* `runScript` passes `-n` unless its `newRepository` argument is `false`, so backups go to the repository `es-migrations-backup`; a run with `-r <repository>` (e.g. the probe repository of `_createProbeRepository()`) needs `newRepository = false` and the test removes its snapshots and the repository in a `finally` block. Snapshots accumulate across tests; call `clearSnapshots()` at the start of a test whose outcome depends on which backups exist, and list them with `_getTenantSnapshots()`.
* A partial backup holds only the indices the run used (`backup:onlyUsedIndices`) — damage and check only indices your fixture's migrations use.
* A run of the `fail` fixture (its migrations use `documents`, `users` and `files`; it fails on `files`) leaves consistent pre-run data, a `meta` index, aliased indices and a retained partial backup — the usual starting point. Then:
    * `_damageDocuments()` overwrites every document's `content` in `documents`, `_expectDocumentsRestored()` proves a restore brought them back;
    * `_simulateInterruptedMigration()` marks the `meta` index `inProgress` and write-blocks the tenant, as a killed run would leave it.
* `_createUnsuccessfulSnapshot()` creates the newest backup in the PARTIAL or FAILED state (an index without an allocated shard); it needs the aliased `documents` index, so run the loader first, and delete the returned snapshot in a `finally` block.
* Dev mode (`-d`) takes a full backup before migrating unless the same run has just restored a full one (`createSnapshot` skips it while `_fullSnapshot` is set). On the next `-d` run it restores the latest full backup — or, when the tenant is marked `inProgress` and no full backup exists, the latest backup of any kind — and restores nothing when no such backup exists. Clear the snapshots first, since backups of other tests would otherwise be picked up.

## Older engine ranges

A fixture can map a version range to an older engine in its `versions.js`, e.g. `es-migrations2` for `0.0.0`–`1.x` and `es-migrations3` from `2.0.0` (`crossMajorRestore`). Migrations of an `es-migrations1` or `es-migrations2` range are CommonJS `.cjs` files (`` require(`Migration`) ``, `module.exports`). One loader run never leaves the range of its first pending migration, so a test runs the loader once per range.

## Other fixture shapes

* A fixture may declare an index the test data does not create (e.g. `` EMPTY: { name: `empty` } `` in `reindexEmptyMapping`); create it in the test before the run (`_createIndexWithoutMapping()`).
* To observe values inside workers, gather them in the master's `afterAll` through `this.UTILS.postWorkers` and `this.UTILS.note` the result — notes reach the output only on success. Keep fixture output small: everything printed counts against the `maxBuffer` of `runScript`.
* Loader-only behaviour (arguments, credentials, version ranges) belongs to the `Loader tests` block; the deploy script has its own `deploy.test.js`.

## Verifying what a scenario cannot reach

* **Outdated indices.** `index.version.created` cannot be set, so `updateIndices`/`_updateIndex` run on real data only with indices created by an older ES. Start an older Elasticsearch distribution (one the local cluster can restore snapshots from) side by side on other ports, with command-line settings only: `path.repo` shared with the local cluster and `reindex.remote.whitelist` listing the local cluster. Run a remote reindex on the older instance to pull the test tenant from the local cluster, snapshot it there into a repository under the shared `path.repo`, register that repository read-only in the local cluster, delete the tenant there and restore the snapshot. The restored indices carry the old `index.version.created`; a BULK node over such a main index writes into a new index (`isIndexOutdated` in `process.js` `_prepareOutputIndex`), and any successful run updates the remaining ones after the migrations (`updateIndices`) — but only those created by an older ES major, so verifying `updateIndices` needs a distribution of the previous major.
* **Temporary injections.** To force a path the data cannot reach (all indices outdated, a failing reindex task, a failing status check), copy the engine file outside the repository, edit the original in place, run the scenario, then restore the original from the copy and confirm it is identical (`git diff --no-index <copy> <file>` prints nothing) — `git diff` against the index cannot tell an injection from your uncommitted change.
* **Leave the environment as you found it.** Stop the extra ES process, delete its data and log folders, unregister and delete any probe repository and its files, clear the test tenant's snapshots (`clearSnapshots()` or `npm run data:migrate migrationinternaltest -- -m test/version3/fail -n --clear`) and recreate the tenant with `createTestData`. Never change the configuration files of an ES installation.
