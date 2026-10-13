# es-migrations-backend

In-house Elasticsearch migration engine — the backend of the Circularo ES migration tool. The consumer (the Circularo backend's loader) hands it the migration classes pending for one tenant; the engine merges them into migration nodes, orders the nodes into a dependency graph by the indices they read and write, runs them in parallel child processes and worker threads, and protects the tenant with a write block and a snapshot that is restored when anything fails. Pure ESM (`"type": "module"`), no build step, Node 22.15 or newer (`module.registerHooks`, `import.meta.dirname`). Dependencies: `es-odm` (all ES access, alias↔index handling), Lodash, nconf, bunyan, `uuid`.

## Branches are engine major versions

* The consumer installs this repository by branch — `es-migrations1`, `es-migrations2` and `es-migrations3` in Circularo-backend's `package.json` point at `#v1`, `#v2` and `#v3` — and its `elasticsearch/migrations/versions.js` maps migration version ranges onto those engine majors. `v3` is the current engine; `v1`/`v2` exist only to replay the frozen migration folders of their ranges. `master` is not consumed by anything.
* The consumer does not commit a lockfile, so every install of Circularo-backend takes the current tip of the branch — whatever lands on `v3` ships with the next consumer install. The `version` in `package.json` selects nothing.
* Released migrations are frozen artifacts in the consumer, so an engine major must keep running every migration already shipped for its range. Keep a change to the migration-facing contract backward compatible; a breaking change is a new engine major (new branch, new `es-migrations<N>` dependency and `versions.js` range in the consumer).

## Consumer contract

These surfaces are public — treat their names, signatures and semantics as API:

1. **Loader API** — `Migrate` (`lib/Migrate.js`, the package `main`), driven by Circularo-backend's `elasticsearch/lib/loader.js`: `new Migrate(repository)`, `initialize(tenant, esHost, indicesInfo, migrationPath, migrationsConfig, elasticsearchConfig, options)` returning the `Migration` base class, `getCheckMigrationFunction()`, `migrate(migrations, currentVersionString, targetMeta, additional)` resolving to `{ isSuccess, messages }`, and the snapshot helpers `listExistingSnapshots`, `clearSnapshots`, `restoreSnapshot`, `createSnapshot`. The loader instantiates the migrations itself (`new Constructor(version, versionNumbers, position)`) and sets `__filepath`/`__classIndex` on every instance; `indicesInfo` is the consumer's `elasticsearch/migrations/indices.js`.
2. **Migration authoring API** — the `Migration` base class (`lib/Migration.js`: `INFO` keys, `TYPE`, `INDICES`, the hooks and their per-type validation, the reserved member names), `this.UTILS` (built separately for the master in `process.js` and for workers in `worker.js`, both in `_createUtils`), `this.ODM` and `this.DEPENDENCY`, plus the document contract of BULK `migrate()` (`_id` semantics, virtual documents). The consumer's `es-migrations` skill and its `references/engine-reference.md` document this surface for migration authors — read them before changing it, and report every statement a change makes untrue (they live in another repository).
3. **Persistent state** — the loader reads `_meta.version` and `_meta.inProgress` of the `<tenant>_meta` index mapping directly over HTTP (`loadCurrentData`) and recognizes full backups by the name `<snapshotPrefix>_<tenant>_full_<timestamp>` (`_isFullSnapshot`, matching `_createSnapshot`); the engines of the other ranges read and write the same `meta` index and backup names. Keep these keys and the name format unchanged.

The SCRIPT migration type (`lib/ScriptWrapper.js` and the SCRIPT flow in `lib/process.js`) is deprecated and is to be removed in the next engine major: keep it running as it is, but never extend it or build new features on it.

This engine must stay consumer-agnostic: index keys, names and version ranges always come from `indicesInfo`; never hardcode a consumer's indices, tenants or migration versions. The only reserved index name is `meta` (`META_INDEX` in `lib/elastic.js`).

## Architecture (CRITICAL)

| File | Purpose |
|:---|:---|
| `lib/Migrate.js` | Background side: aliasing legacy indices (`migrateToAliases`), dependency resolution, splitting at SERIAL boundaries, merging migrations into nodes (`_createNodes`), the index lock-point graph (`_connectNodes`), tenant lock + backup snapshot, running the graph (`_runGraph`), outdated-index update, `_meta` bookkeeping, restore on failure (`_cleanUp`). |
| `lib/Node.js` | One migration node: merged migrations with their input/output/dependency indices and graph edges; `run` forks `lib/process.js` and talks to it over IPC (`__run`, `__done`, `__error`, `__terminate`). |
| `lib/process.js` | Master side of a node (`MigrationProcess`): re-imports the migration files, builds master `UTILS`, runs the type-specific flow (PUT merge, BULK/DOCUMENTS data pass, SCRIPT painless task, INDICES/SERIAL single `migrate()`), spawns worker threads, generates IDs, re-creates virtual documents, cleans up old indices. |
| `lib/worker.js` | Worker thread (`MigrationWorker`): each thread hosts `concurrency` virtual workers, runs `beforeBulk`/`migrate`/update functions over bulks, builds worker `UTILS`, proxies `postMaster`/ID generation to the master. |
| `lib/Migration.js` | The base class every migration extends: INFO parsing and validation per type, hook dispatch (`_runInitialize`, `_runBeforeBulk`, `_runMigrate`, `_runFinalize`). |
| `lib/elastic.js` | ES client and per-index ODM classes (wrapping `es-odm` `createClass` to track replica/refresh restrictions), index allowance by version (`getAllowedIndices`), tenant lock/unlock, index open/close per node, `callEs`/`sendBulk`/`safeCreateIndex` with retries, `_meta` index checks. |
| `lib/optimizations.js` | Adaptive bulk sizing from sampled average document sizes and the cache of original replica/refresh settings restored after the run. |
| `lib/ScriptWrapper.js` | Builder translating SCRIPT-type migration code into painless (or JS) source. |
| `lib/utils.js` | Virtual-document bookkeeping, note merging, the promise-based thread messaging helper. |
| `lib/logger.js` | bunyan singleton writing JSON lines with the consumer's `uid`; reconfigured per process via `setLoggerConfig`. |
| `config/` | nconf defaults (`config.json`) loaded by `config/config.js` together with env and argv. |

Execution layers: the consumer's process runs `Migrate` (the background); every node runs in its own child process (the master, `process.js`); BULK, DOCUMENTS, INDICES and SERIAL nodes fan out to worker threads (`worker.js`). Each layer imports the migration files itself and holds its own migration instances — nothing is shared in memory between layers.

## Terminology

These terms are routinely confused — keep them apart in code, comments and `.claude/` materials:

* **Migration node** (`lib/Node.js`) — one or more merged migrations run as one child process. Not an ES cluster node (`nodes.info`, the per-host worker computation in `_computeHostsWorkers`) and not Node.js.
* **Background / master / worker** — the background is the consumer's process running `Migrate` (`backgroundToProcessData`/`processToBackgroundData` in code); the master is the node's child process (`process.js`, `UTILS.workerIndex === -1`); workers are the virtual workers inside worker threads (`UTILS.workerIndex` `0…workerCount-1`, `workerCount` = threads × concurrency).
* **Index key / name / alias / real index** — the key is the `INDICES` key of `indicesInfo` (`this.INDICES.DOCUMENTS === 'DOCUMENTS'`, the key of `elastic.odms`); the name is its `name` property; the alias is `<tenant>_<name>`; the real index is `<tenant>_<name>-<uuid>`, replaced whenever a node reindexes.
* **Virtual documents** — documents created through `createDocument`/`forceCreateDocument` or re-keyed by a new `_id`; buffered and written after the data pass (`utils.createDocument`, `_migrateVirtualDocuments`).

## Key invariants

* Data crossing a layer boundary is structured-cloned (`fork` with `serialization: 'advanced'`, worker `postMessage`) — keep IPC payloads plain data (objects, arrays, `Map`, `Set`); functions travel only by their method name (`func.name` in `postWorkers`, `postMaster`, `updateDocument`).
* There is exactly one `Migration` class per layer: the master and the workers redirect the consumer's `migrationPath` to this repo's `lib/Migration.js` via `registerHooks`, and the `DEPENDS_ON` check in `_parseGeneralInfo` relies on that class identity — keep every import of the base class going through that redirection.
* Never let a failure escape without the restore path: an error inside a node must propagate (`__error` → rejected node promise) so that `_runGraph` terminates the running nodes and `_cleanUp` restores the snapshot. Errors cross processes only as `toString()` text — prefix migration-specific messages with `'${migration.version}': `.
* Configuration is read once at module load into module-level constants (`nconf.get(...)` at the top of each module); child processes and worker threads receive the parent's argv, so argv overrides apply in every layer. Runtime overrides from the consumer come only through the loader API — logging (`initialize`'s `migrationsConfig`/`elasticsearchConfig`), the backup repository (`new Migrate(repository)`) and the process/worker layout and repository disabling (`migrate`'s `additional`); route any new per-run override through that API.
* The engine's configuration lives in its own `nconf.Provider` created in `config/config.js` — never import the default `nconf` export elsewhere: it is a process-wide singleton shared with the consumer and es-odm, whose stores would shadow ours, and a store registered under a taken name replaces theirs.
* The `meta` index is never part of a partial backup and a restore of a partial backup never deletes it — its `_meta.inProgress` is the only marker of an interrupted run, and `_restoreSnapshot` clears it only after the data are back. Keep every failure path able to leave `inProgress` set when the restore does not finish.
* Run read-only validations (`_connectNodes`, `checkExistingIndices`) before `lockTenant` and the backup in `_migrate` — a failure after the lock costs a backup and a restore of untouched data.
* Check every ES task the engine waits for (`_waitForReindex`, the SCRIPT task) for `error`, `response.failures` and `response.canceled` — ES reports rejected documents only among the failures. A wait that gives up cancels the task before deleting its destination index.
* Order, compare and key migrations by `_versionNumbers` (always `<major>.<minor>.<patch>[:<position>]`, as `_sortNodes`, `getAllowedIndices` and `UTILS.note` do); `version` is display text for messages only — the consumer's language migration (`addLanguageMigration` in the loader) is named `language_update` and never runs on the test tenant, so no scenario catches code that parses `version`.
* Members a migration must not define (`_initialize` and the `_run*`/`_parse*`/`__*` internals, `version`, `_versionNumbers`, `_info`, `UTILS`, `ODM`, `DEPENDENCY`) are enforced in the `Migration` constructor — add every new internal member of the base class to that list.

## Coding standards

* **Imports:** always `import`/`export`, never `require`/`module.exports`. Local imports include the `.js` extension and use relative paths.
* **Formatting:** 4-space indentation, always semicolons, always strict equality (`===`/`!==`), `const` by default (`let` only when necessary, never `var`), arrow functions with parentheses.
* **Strings:** always backticks (`` ` ``) — the `@stylistic/quotes` eslint rule enforces it; the only exceptions are `import` statements and quoted property keys. Template literals over concatenation (`prefer-template`).
* **`void 0`:** used throughout instead of the `undefined` literal — follow suit.
* **JSDoc:** every function/method documents its parameters and, unless it is synchronous and returns nothing, its return type (`@returns {Promise<Type>}`), with the parameter name before its type — `@param tenant {string}`, not `@param {string} tenant`.
* **Lodash:** prefer it for type checks and object/array manipulation (`_.isNil()`, `_.isEmpty()`, `_.castArray()`, ...).
* **Naming:** prefix module-internal functions with `_`; double-underscore members of `Migration` are engine state hidden from migrations (non-enumerable `Object.defineProperty`).
* **Logging:** use `lib/logger.js`; `console.log` only for operator instructions that must survive any logger configuration (the recovery hints in `lib/Migrate.js`).
* **Dependencies:** versions in `package.json` are pinned exactly — never `^`/`~`, and never a `file:` or link path on a branch the consumer installs. Do not add or upgrade a dependency as a side effect of another change.

## Testing

This repository has no tests of its own. The engine's suite lives in Circularo-backend's `elasticsearch/test/` (`version3.test.js` plus one fixture migration folder per scenario under `version3/`) and is run there with `npm run migration:test`; it drives the consumer's loader against the `es-migrations3` installed in that checkout's `node_modules`, on its own tenant `migrationinternaltest`. A behaviour change needs a scenario there — report it, since it lands in the other repository. Follow the `engine-testing` skill to write, prove and run these scenarios.

Prove every bug fix with a scenario that fails on the unfixed engine before fixing it, then rerun it together with the related existing scenarios. Code paths that depend on indices created by an older ES version (`updateIndices`, `_updateIndex`, and the `isIndexOutdated` branch of `process.js` `_prepareOutputIndex` that moves a BULK node to a new index) cannot be covered by a scenario — `index.version.created` is a private setting — so verify them manually against tenant indices restored from a snapshot taken by an older ES.

## Working rules

* Do not modify files outside the direct scope of the request (the sole exception is the `.claude/` correction rule below), and do not restructure the ones inside it — splitting a module, moving functions or renaming existing symbols is a task of its own, never a side effect.
* After finishing code changes — once, at the end of the task — run `npx eslint --quiet` on the changed files and fix the reported errors before wrapping up.
* Chat with the user in their preferred language. Everything else — code, comments, commit messages, documentation, instructions to sub-agents — must be strictly in English unless explicitly requested otherwise.
* Keep scripts, commands and anything path-related portable across Windows, Linux and macOS.
* Keep `.claude/` materials in sync by correction only: when a change renames, moves or deletes something they cite by name (a path, exported symbol, config key, message type), grep them for the old name at the end of the task and correct the hits in place — the smallest possible edit, leaving the surrounding text alone. A purely additive change that follows the existing conventions requires no `.claude/` change at all.
* Never add to `.claude/` materials as a side effect of another task. Report — do not write — a convention or invariant that nothing documents yet, and code that contradicts a documented rule. Keep the report to a sentence or two, propose the exact wording and the target file, and ask the user to approve that wording first — a wrong invariant in the suite costs more than a missing one.
