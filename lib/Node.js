import _ from 'lodash';
import { fork } from 'node:child_process';
import path from 'path';

import elastic from './elastic.js';
import optimizations from './optimizations.js';
import utils from './utils.js';
import { SYNCHRONISATION_TYPES } from './synchronisationTypes.js';

/** @typedef {import('./Migration.js').default & import('./Migration.js').MigrationInternals} Migration */

class Node {
    /**
     * @param migration {Migration=} The first migration of the node
     */
    constructor(migration) {
        /**
         * Node type, corresponds to the migration types
         * @type {string}
         */
        this._type = void 0;

        /**
         * List of all migrations in this node
         * @type {Array<Migration>}
         */
        this._migrations = [];

        /**
         * Index of this node for BULK-like types
         * @type {string | undefined}
         */
        this._index =  void 0;

        /**
         * List of all input indices, includes main index
         * @type {Array<string>}
         */
        this._inputIndices = [];

        /**
         * List of all output indices, includes main index
         * @type {Array<string>}
         */
        this._outputIndices = [];

        /**
         * List of all dependency indices
         * @type {Array<string>}
         */
        this._dependencyIndices = [];

        /**
         * List of all input points === nodes that must be completed before this node can be run
         * @type {Array<Node>}
         */
        this._inputPoints = [];

        /**
         * List of all output points === nodes that cannot run until this node is completed
         * @type {Array<Node>}
         */
        this._outputPoints = [];

        /**
         * Is node finished?
         * @type {boolean}
         */
        this._finished = false;

        /**
         * When node is running, this is the running promise
         * @type {Promise<Node> & {terminate?: () => void}}
         */
        this._promise = void 0;

        /**
         * Child process
         * @type {import('node:child_process').ChildProcess}
         */
        this._process = void 0;

        if (migration) {
            this.addMigration(migration);
        }
    }

    /**
     * Adds migration into this node
     * @param migration {Migration}
     */
    addMigration(migration) {
        if (!this._type) {
            this._type = migration._info.type;
        } else if (this._type === SYNCHRONISATION_TYPES.STOP || this._type === SYNCHRONISATION_TYPES.SERIAL || this._type === SYNCHRONISATION_TYPES.INDICES) {
            throw Error(`'${migration.version}': this type cannot be merged.`);
        }

        //Fallback from other types to SCRIPT or BULK
        if (this._type !== migration._info.type) {
            if ((this._type === SYNCHRONISATION_TYPES.PUT && migration._info.type === SYNCHRONISATION_TYPES.SCRIPT) ||
                (this._type === SYNCHRONISATION_TYPES.SCRIPT && migration._info.type === SYNCHRONISATION_TYPES.PUT)) {
                //Only PUT and SCRIPT are presented so far -> SCRIPT with reindex can make it
                this._type = SYNCHRONISATION_TYPES.SCRIPT;
            } else {
                //Other types -> BULK
                this._type = SYNCHRONISATION_TYPES.BULK;
            }
        }

        this._migrations.push(migration);
        if (migration._info.isProcessed) {
            throw Error(`Migration '${migration.version}' has been already processed.`);
        } else {
            migration._info.isProcessed = true;
        }

        const migrationInfo = migration._info;
        if (migrationInfo.index) {
            if (!_.isEmpty(this._index) && this._index !== migrationInfo.index) {
                throw Error(`Merging wrong main indices: ${this._index} and ${migrationInfo.index} from migration '${migration.version}'.`);
            } else {
                this._index = migrationInfo.index;
            }

            this._inputIndices.push(migrationInfo.index);
            this._outputIndices.push(migrationInfo.index);
        }
        if (migrationInfo.inputIndices) {
            this._inputIndices.push(...migrationInfo.inputIndices);
        }
        if (migrationInfo.outputIndices) {
            this._outputIndices.push(...migrationInfo.outputIndices);
        }
        if (migrationInfo.dependencyIndices) {
            this._dependencyIndices.push(...migrationInfo.dependencyIndices);
        }

        this._inputIndices = _.uniq(this._inputIndices);
        this._outputIndices = _.uniq(this._outputIndices);
        this._dependencyIndices = _.uniq(this._dependencyIndices);
    }

    /**
     * Connects this node to another one
     * @param node {Node}
     */
    connectTo(node) {
        if (!this._outputPoints.includes(node)) {
            this._outputPoints.push(node);
            node._inputPoints.push(this);
        }
    }

    /**
     * Checks if this node can run
     * @returns {boolean}
     */
    canRun() {
        if (this._finished) {
            return false;
        } else {
            return this._inputPoints.every((inputPoint) => inputPoint._finished);
        }
    }

    /**
     * Runs this node as a new process and adds its promise to an array
     * @param runningNodes {Array<Promise<Node>>}
     * @param globalMessages {import('./utils.js').NoteMessages=} Not needed by the dummy input node
     * @param metadata {import('./Migrate.js').MigrationMetadata=} Not needed by the dummy input node
     * @param hostWorkers {Map<string, number>=} Not needed by the dummy input node
     * @param workerNumbers {[number | undefined, number | undefined]=} Not needed by the dummy input node
     */
    run(runningNodes, globalMessages, metadata, hostWorkers, workerNumbers) {
        if (_.isNil(this._type)) {
            //Starting (dummy) node
            this._promise = Promise.resolve(this);
            runningNodes.push(this._promise);

        } else {
            const myProcess = fork(path.join(import.meta.dirname, `process.js`), process.argv.slice(2), {
                serialization: `advanced`
            });
            myProcess._promise = void 0;
            myProcess._sendMessage = function (data) {
                let myResolve, myReject;
                const promise = new Promise((resolve, reject) => {
                    myResolve = resolve;
                    myReject = reject;
                });
                //Marked as handled - when sending fails, nobody awaits the promise, but it may still be rejected once the process closes
                promise.catch(() => {});
                this._promise = { promise, resolve: myResolve, reject: myReject };
                this.send(data);
                return promise;
            };

            myProcess.on(`message`, (message) => {
                switch (message.type) {
                    case `__done`: {
                        myProcess._promise.resolve(message.returnValue ?? {});
                        break;
                    }

                    case `__error`: {
                        const errorMessage = message.returnValue?.message ?? `Unknown error`;
                        try {
                            myProcess._promise.reject(errorMessage);
                        } catch (e) {
                            throw Error(errorMessage, { cause: e });
                        }
                        break;
                    }

                    default: {
                        const errorMessage = `Unexpected message '${message?.type}' from the process of the node with migration(s) [${this._migrations.map((migration) => migration.version).join(`, `)}].`;
                        try {
                            myProcess._promise.reject(errorMessage);
                        } catch (e) {
                            throw Error(errorMessage, { cause: e });
                        }
                    }
                }
            });

            myProcess.on(`error`, () => {
                //Failed communication with the process (e.g. it has already ended) - its end is handled in the "close" event
            });

            myProcess.on(`close`, (code, signal) => {
                //Emitted once the process has ended and all its messages have been received - if the node has not been settled yet, the process ended unexpectedly (crash, out of memory, kill)
                myProcess._promise?.reject(`Process of the node with migration(s) [${this._migrations.map((migration) => migration.version).join(`, `)}] has exited unexpectedly (exit code '${code}', signal '${signal}').`);
            });

            this._process = myProcess;
            this._promise = this._run(globalMessages, metadata, hostWorkers, workerNumbers);
            this._promise.terminate = () => {
                if (!this._process.connected) {
                    //Process has already ended
                    return;
                }

                try {
                    this._process.send({
                        type: `__terminate`
                    });
                } catch (e) {
                    //Nothing
                }
            };
            runningNodes.push(this._promise);
        }
    }

    /**
     * Finishes node running, must be called once the run promise is finished
     * Removes the promise from an array and returns new nodes that may run (if any)
     * @param runningNodes {Array<Promise<Node>>}
     * @returns {Array<Node>}
     */
    finish(runningNodes) {
        this._finished = true;
        const migrationArrayIndex = runningNodes.indexOf(this._promise);
        runningNodes.splice(migrationArrayIndex, 1);
        delete this._promise;

        return this._outputPoints.filter((outputPoint) => outputPoint.canRun());
    }

    /**
     * Runs migration in a new process
     * @param globalMessages {import('./utils.js').NoteMessages}
     * @param metadata {import('./Migrate.js').MigrationMetadata}
     * @param hostWorkers {Map<string, number>}
     * @param workerNumbers {[number | undefined, number | undefined]}
     * @returns {Promise<Node>}
     */
    async _run(globalMessages, metadata, hostWorkers, workerNumbers) {
        const allAverageDocumentSizes = optimizations.getAverageDocumentSizes();
        const myAverageDocumentSizes = {};

        const allRestrictions = optimizations.getRestrictions();
        const myRestrictions = {
            enabled: allRestrictions.enabled,
            fields: allRestrictions.fields,
            data: {}
        };

        const RandomOdm = Object.values(elastic.odms)[0];

        const allIndices = _.compact(_.uniq([...this._inputIndices, ...this._outputIndices]));
        for (const index of allIndices) {
            const alias = elastic.odms[index].alias;

            const indexAverageDocumentSize = allAverageDocumentSizes?.[alias];
            if (indexAverageDocumentSize && indexAverageDocumentSize >= 1) {
                myAverageDocumentSizes[alias] = indexAverageDocumentSize;
            }

            for (const [index, data] of Object.entries(allRestrictions.data)) {
                const dataAlias = RandomOdm._parseIndex(index).alias;
                if (alias === dataAlias) {
                    myRestrictions.data[index] = data;
                }
            }
        }

        const returnValue = await this._process._sendMessage({
            type: `__run`,
            data: {
                metadata: metadata,
                hostWorkers: hostWorkers,
                workerNumbers: workerNumbers,

                restrictions: myRestrictions,
                averageDocumentSizes: myAverageDocumentSizes,

                type: this._type,
                index: this._index,
                inputIndices: this._inputIndices,
                outputIndices: this._outputIndices,
                migrations: this._migrations.map((migration) => {
                    return {
                        filepath: migration.__filepath,
                        classIndex: migration.__classIndex,
                        version: migration.version,
                        versionNumbers: migration._versionNumbers,
                    };
                }),
                backgroundToProcessData: this._migrations.map((migration) =>
                    migration._info.dependencyMigrations.map((dependencyMigration) =>
                        dependencyMigration.__finalMigrationData
                    )
                )
            }
        });
        utils.mergeNotes(globalMessages, returnValue.messages);
        for (let i = 0; i < this._migrations.length; i++) {
            this._migrations[i].__finalMigrationData = returnValue.processToBackgroundData[i];
        }

        for (const outputIndex of this._outputIndices) {
            const alias = elastic.odms[outputIndex].alias;
            const newAverageDocumentSizes = returnValue.averageDocumentSizes?.[alias];
            if (newAverageDocumentSizes && newAverageDocumentSizes >= 1) {
                optimizations.updateAverageDocumentSizes(alias, newAverageDocumentSizes);
            }

            const newRestrictionsData = returnValue.restrictions?.data;
            if (newRestrictionsData) {
                for (const [index, data] of Object.entries(newRestrictionsData)) {
                    const dataAlias = RandomOdm._parseIndex(index).alias;
                    if (alias === dataAlias) {
                        optimizations.updateRestrictions(index, data);
                    }
                }
            }
        }

        return this;
    }
}

export default Node;
