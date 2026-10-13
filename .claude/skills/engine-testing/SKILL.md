---
name: engine-testing
description: >-
  Proves engine changes with scenarios in the consumer's engine test suite (Circularo-backend elasticsearch/test/version3.test.js plus one fixture migration folder per scenario under elasticsearch/test/version3/) — writing a scenario that fails on the unfixed engine, running single tests or the whole file, building deterministic scenarios (bulk boundaries, worker counts and slices, interrupted runs, dev mode, older engine ranges) and verifying what a scenario cannot reach. Use this skill whenever you fix or change anything under lib/, need a test or fixture for the engine or the loader, want to reproduce an engine bug, run or debug version3.test.js, or the user mentions "test", "scenario", "fixture", "runScript", "migration:test", "reproduce", "version3" or files under elasticsearch/test/. Critically: this repository has no tests of its own — every scenario lives in Circularo-backend, must fail on the unfixed engine before you fix anything, and a scenario that depends on bulk order, worker slices or backups must assert that precondition instead of trusting it.
---

# Engine testing

Where the suite lives and the obligation to prove every fix with a failing scenario are stated in the Testing section of `CLAUDE.md`. This skill is the procedure. The deterministic-scenario recipes are in `references/scenario-techniques.md` — read it whenever a scenario depends on how data is split, ordered or backed up.

## Before you start

* Make sure the suite runs THIS working tree: Circularo-backend's `node_modules/es-migrations3` must resolve to the engine checkout (a linked `file:` install). If it resolves to an installed copy, stop and ask the user — linking it changes the consumer's `package.json`, which is the user's call and is never committed.
* Elasticsearch must be running locally. Run one test process at a time: the tests share the cluster, the tenant and the backup repository, so never start a second mocha run (or a deploy, or any `data:migrate`) while one is running.
* Use the suite's tenant only: the test data live in `migrationinternaltest`, and a run also takes backups into `es-migrations-backup`, sets persistent cluster settings and — with `-i` — temporarily makes every other snapshot repository read-only. Never run `data:migrate` against any other tenant to test the engine.

## Writing a scenario

1. **Name the defect as an observable outcome.** Decide what the run must do on the fixed engine (fail with a specific message, leave specific data, release the tenant) and what it does today.
2. **Create the fixture folder** under `elasticsearch/test/version3/`, named after the scenario. Copy `indices.js` and `versions.js` from `fail/`, then add migrations as `<major>.<minor>/<patch>.js` — `1.0/1.js` is version `1.0.1`. Start every migration file from an existing one, never from memory; `fail/1.0/1.js` is the minimal BULK:

    ```js
    import Migration from 'Migration';

    class MyMigration extends Migration {
        static get INFO() {
            return {
                TYPE: this.TYPE.BULK,
                INDEX: this.INDICES.DOCUMENTS
            };
        }

        async migrate(doc) {    //This is OK
            doc.content = `New content`;
        }
    }

    export default [MyMigration];
    ```

    Several classes in the exported array of one file become `1.0.1:1`, `1.0.1:2`, …. Migrations of the same `INDEX` are usually merged into one migration node, but the engine decides that (`_createNodes` in `lib/Migrate.js`) — assert the grouping your scenario relies on with `_getStartedNodes` (see the reference).
3. **Add the test** to the `describe` block of `version3.test.js` that matches the topic; every block's `beforeEach` recreates the tenant with `createTestData`. Follow the existing shape:

    ```js
    it(`Cannot create document with a non-string ID`, async () => {
        //============================================ Runs from 0.0.0 ============================================
        const result = runScript(`test/version3/createDocumentInvalidId`);
        console.log(result.out);
        expect(result.hasError).to.be.true;

        //================================================= TESTS =================================================
        {
            expect(result.out).to.include(`'1.0.1': ID of the new document in 'createDocument' function has to be a string.`);
        }
    });
    ```

    * `runScript(path, directOutput, additionalArguments, newRepository)` (from `bootstrapTests.js`, like `client`, `getBulk`, `createTestData` and `clearSnapshots`) runs the loader for `migrationinternaltest` with `-m <path> -n` plus your extra loader options (`-p`, `-s`, `-d`, `-i`, `-u`); `newRepository = false` omits `-n` for a run with `-r <repository>`. The path is relative to Circularo-backend's `elasticsearch/` folder.
    * It returns `{ out, err, hasError }`; `err` is filled only when the run fails. `hasError` is also set when the output exceeds the `maxBuffer` of `runScript`, with `out` truncated — keep fixture output small. `directOutput = true` streams the output instead of capturing it; use it only for debugging.
4. **Assert on the outcome, not only the exit code.**
    * Match log lines with `include` — engine log records are JSON lines, not plain text lines.
    * Check `` `${result.out}${result.err}` `` for loader errors — the loader prints some of them to stderr.
    * Assert on `this.UTILS.note` output (printed as `'<version>': <message>`) only in scenarios that succeed — the loader prints the notes only then.
    * Check the data through `client` or `getBulk`, and finish every scenario that locks the tenant with `await _expectTenantReleased()` — it catches a forgotten write block, restriction or `inProgress` marker.
    * Reuse the helpers at the bottom of `version3.test.js` before writing new ones (most of them are `async` — `await` them); read them there rather than from memory.
5. **Assert your preconditions.** When the scenario only shows the defect for a particular bulk order, worker split or backup state, check that state in the test before running the loader (see the reference) — otherwise a future change of ES or of the test data silently turns the test into one that always passes.
6. **Clean up what `beforeEach` does not.** The tenant's indices are recreated before every test, but indices outside the tenant, extra snapshot repositories, snapshots you create by hand and temporary files must be removed in a `finally` block of the test that created them.

## Proving and running

* Run the new test against the unfixed engine first and read the failure: it must fail on the assertion that describes the defect, not on a typo in the fixture or a missing precondition.
* If the scenario passes on the unfixed engine, the scenario is wrong, not the analysis finished: check its preconditions (bulk order, worker split, which migration runs where) and adjust the fixture until it reproduces the defect. Only when the changed path truly cannot be reached by a fixture (for example the interactive TTY branch of the loader) keep the test as a regression guard with a comment saying so, verify the change manually (see below) and tell the user.
* Only then change the engine.
* Run a single test from the Circularo-backend root: `npx mocha elasticsearch/test/version3.test.js --timeout 1800000 -g "<title or regex>"`. `-g` takes a regular expression, so `"title one|title two"` runs a related set.
* After the fix, rerun the new test together with the existing tests of the same area (the whole `describe` block is usually the right unit).
* At the end of an engine change, run the whole `version3.test.js` once — every test goes through the loader and the backup/restore path, so a change in `Migrate.js`, `elastic.js` or the loader can break unrelated scenarios. The whole file runs for many minutes; start it as a background command rather than inside a short tool timeout.
* `npm run migration:test` runs every `*.test.js` under `elasticsearch/test` — `deploy.test.js` as well; the v1/v2 suites are `describe.skip`ped, their engines need the older Elasticsearch versions they were built for. Run it only when the user asks.
* Run `npx eslint --quiet` on the changed test file and fixtures in Circularo-backend as well; that repository's eslint config applies to them.

## When a scenario cannot reach the path

Some behaviour cannot be produced by a fixture: indices created by an older ES (see `CLAUDE.md`), bulk items rejected with status 429 (`elastic.js` `_retryRejectedItems`), failed or canceled ES tasks, logger levels the consumer config does not enable, the interactive loader prompt. Verify those manually as described in the reference — an older ES side by side, or a temporary injection in a backup copy of the engine file that you restore afterwards — and report to the user which part was verified only manually.

## Reference files

* `.claude/skills/engine-testing/references/scenario-techniques.md` — recipes for deterministic scenarios and manual verification.
* Circularo-backend `elasticsearch/test/version3.test.js` — the suite, its `describe` blocks and helpers.
* Circularo-backend `elasticsearch/test/bootstrapTests.js` — `runScript`, `clearSnapshots`, `createTestData`, `getBulk`, the test client.
* Circularo-backend `elasticsearch/test/version3/fail/` — the fixture to copy `indices.js` and `versions.js` from.

## Boundaries

* What the engine guarantees to migration authors (hooks, `UTILS`, `_id` semantics) is the consumer's `es-migrations` skill and its `references/engine-reference.md` — read them to decide what a scenario should expect.
* Architecture and invariants are in `CLAUDE.md`.
* The consumer's deploy script has its own tests in `elasticsearch/test/deploy.test.js`; application tests (`sources/test/`) are out of scope.
