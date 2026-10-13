import _ from 'lodash';
import os from 'os';
import { registerHooks } from 'module';
import { Worker } from 'node:worker_threads';
import path from 'path';
import { pathToFileURL } from 'url';
import { v4 as uuid } from 'uuid';

import elastic from './elastic.js';
import utils from './utils.js';
import logger from './logger.js';
import optimizations from './optimizations.js';
import { SYNCHRONISATION_TYPES } from './synchronisationTypes.js';

import nconf from '../config/config.js';
const CORRECT_SETTINGS = nconf.get(`es:correctSettings`);
const CHECK_INTERVALS = nconf.get(`es:checkIntervals`);
const ALWAYS_NEW_INDICES = nconf.get(`options:optimizations:alwaysNewIndices`);
const REPORT_SECONDS = nconf.get(`options:reportSeconds`);
const PROCESS = nconf.get(`options:parallelization:process`);

/** @typedef {import('./Migration.js').default & import('./Migration.js').MigrationInternals} Migration */
/** @typedef {typeof import('./Migration.js').default} MigrationClass */
/** @typedef {import('./elastic.js').OdmClass} OdmClass */
/** @typedef {import('./utils.js').VirtualDocuments} VirtualDocuments */
/** @typedef {import('./utils.js').NoteMessages} NoteMessages */

/** @type {boolean} */
let isTerminated = false;

/** @type {NoteMessages} */
const MESSAGES = {};

/**
 * <Hostname> -> <optimalWorkers>
 * @type {Map<string, number>}
 */
let hostWorkers;
/**
 * [<PhysicalWorkers>, <WorkerConcurrency>], both are optional
 * @type {[number | undefined, number | undefined]}
 */
let workerNumbers;

/** @type {MigrationProcess} */
let migrationProcess;

process.on(`message`, async (value) => {
    try {
        if (value?.type === `__run`) {
            const data = value.data;

            if (data.metadata.migrationsConfig) {
                logger.setLoggerConfig(data.metadata.migrationsConfig, data.metadata?.options?.loggerUid);
            }

            logger.debug(`Started new process with PID '${process.pid}'`);

            hostWorkers = data.hostWorkers;
            workerNumbers = data.workerNumbers;

            await elastic.createElastic(data.metadata.tenant, data.metadata.esHost, data.metadata.indicesInfo, data.metadata.elasticsearchConfig, data.metadata.options?.loggerUid);
            optimizations.setRestrictions(data.restrictions);
            optimizations.setAverageDocumentSizes(data.averageDocumentSizes);

            const checkPath = pathToFileURL(data.metadata.migrationPath).toString();
            registerHooks({
                resolve: (specifier, context, nextResolve) => {
                    const autoPath = nextResolve(specifier, context);
                    if (autoPath?.url === checkPath) {
                        autoPath.url = pathToFileURL(path.join(import.meta.dirname, `Migration.js`)).toString();
                    }

                    return autoPath;
                }
            });

            //Fill constructors
            for (let migrationIndex = 0; migrationIndex < data.migrations.length; migrationIndex++) {
                const migrationData = data.migrations[migrationIndex];
                const migrationImport = (await import(pathToFileURL(migrationData.filepath))).default;
                migrationData.Constructor = _.castArray(migrationImport)[migrationData.classIndex];
            }

            migrationProcess = new MigrationProcess(data.type, data.index, data.inputIndices, data.outputIndices, data.migrations, data.backgroundToProcessData);

            const processToBackgroundData = await migrationProcess.run(data.metadata, data.backgroundToProcessData);

            _sendAndExit({
                type: `__done`,
                returnValue: {
                    messages: MESSAGES,
                    processToBackgroundData: processToBackgroundData,
                    averageDocumentSizes: optimizations.getAverageDocumentSizes(),
                    restrictions: optimizations.getRestrictions(),
                }
            }, 0);

        } else if (value?.type === `__terminate`) {
            if (!isTerminated) {
                isTerminated = true;

                if (migrationProcess?._workers) {
                    for (const worker of migrationProcess._workers) {
                        worker.postMessage({
                            type: `__terminate`
                        });
                    }
                }
            }

        } else {
            throw Error(`Unknown message type '${value?.type}'`);
        }

    } catch (e) {
        _sendAndExit({
            type: `__error`,
            returnValue: {
                message: e.toString()
            }
        }, 2);
    }
});

class MigrationProcess {
    /**
     * @param type {string}
     * @param index {string=}
     * @param inputIndices {Array<string>=}
     * @param outputIndices {Array<string>=}
     * @param migrations {Array<{Constructor: MigrationClass, filepath: string, classIndex: number, version: string, versionNumbers: string}>=}
     * @param backgroundToProcessData {Array<Array<*>>=}
     */
    constructor(type, index = void 0, inputIndices = [], outputIndices = [], migrations = [], backgroundToProcessData = []) {
        /**
         * Node type, corresponds to the migration types
         * @type {string}
         */
        this._type = type;

        /**
         * Index of this node for BULK-like types
         * @type {string | undefined}
         */
        this._index = index;

        /**
         * List of all input indices, includes main index
         * @type {Array<string>}
         */
        this._inputIndices = inputIndices;

        /**
         * List of all output indices, includes main index
         * @type {Array<string>}
         */
        this._outputIndices = outputIndices;

        /**
         * List of all migrations in this node
         * @type {Array<Migration>}
         */
        this._migrations = [];
        for (let migrationIndex = 0; migrationIndex < migrations.length; migrationIndex++) {
            const migrationData = migrations[migrationIndex];
            const myMigration = new migrationData.Constructor(migrationData.version, migrationData.versionNumbers, void 0);
            myMigration.__filepath = migrationData.filepath;
            myMigration.__classIndex = migrationData.classIndex;

            for (let dependencyMigrationIndex = 0; dependencyMigrationIndex < myMigration._info.dependencyMigrations.length; dependencyMigrationIndex++) {
                myMigration.DEPENDENCY[myMigration._info.dependencyMigrations[dependencyMigrationIndex]] = backgroundToProcessData[migrationIndex][dependencyMigrationIndex];
            }
            Object.freeze(myMigration.DEPENDENCY);

            Object.freeze(myMigration.ODM);

            this._migrations.push(myMigration);
        }

        /**
         * Worker threads
         * @type {Array<Worker & import('./utils.js').ThreadMessenger>}
         */
        this._workers = [];

        /** @type {number} */
        this._workerCount = 0;

        /** @type {number} */
        this._initialIndexDocuments = void 0;

        /** @type {Array<number>} */
        this._workersProcessedDocuments = void 0;

        /** @type {ReturnType<typeof setInterval>} */
        this._reporter = void 0;

        /**
         * Generated IDs for ODM models
         * Alias -> WorkerIndex -> Set(IDs)
         * @type {Map<string, Map<number, Set<string>>>}
         */
        this._generatedIDs = new Map();

        /**
         * @type {Set<string>}
         */
        this._generatedIDsMutexes = new Set();
    }

    /**
     * Main function
     * @param metadata {import('./Migrate.js').MigrationMetadata}
     * @param backgroundToProcessData {Array<Array<*>>}
     * @returns {Promise<Array<*>>}
     */
    async run(metadata, backgroundToProcessData) {
        logger.info(`Started node with migration(s) [${this._migrations.map((migration) => migration.version).join(`, `)}].`);
        const start = process.hrtime();

        try {
            await elastic.openIndices(this);

            switch (this._type) {
                case SYNCHRONISATION_TYPES.STOP: {
                    this._createUtils();

                    this._migrations[0].UTILS.note(this._migrations[0]._info.message);
                    break;
                }

                case SYNCHRONISATION_TYPES.SERIAL:
                case SYNCHRONISATION_TYPES.INDICES: {
                    await this._createWorkers(metadata, backgroundToProcessData);
                    this._createUtils();

                    this._reporter = setInterval(this._periodicReport.bind(this), REPORT_SECONDS * 1000);

                    //These are easy
                    await this._migrations[0]._runInitialize();

                    clearInterval(this._reporter);

                    await this._finalizeWorkers();
                    break;
                }

                case SYNCHRONISATION_TYPES.BULK: {
                    const MyOdm = elastic.restrictedOdms[this._index];
                    await this._createWorkers(metadata, backgroundToProcessData);
                    this._createUtils(MyOdm);

                    //Create new indices if necessary
                    const outputData = await this._prepareOutputIndex(MyOdm);

                    this._reporter = setInterval(this._periodicReport.bind(this), REPORT_SECONDS * 1000);

                    //Call initialize
                    await this._prepareMigrations(MyOdm);

                    _checkTermination();

                    //Migrate data using worker threads
                    const migratedData = await this._migrateData(MyOdm);
                    _checkTermination();

                    //Call finalize, then migrate to-be-created documents using single worker thread
                    const { virtualDocuments, toDelete } = await this._migrateVirtualDocuments(MyOdm, migratedData.virtualDocuments, migratedData.toDelete);

                    await this._finalizeWorkers();

                    clearInterval(this._reporter);
                    _checkTermination();

                    //Delete old indices OR delete records
                    await this._cleanIndices(outputData, virtualDocuments, toDelete);

                    break;
                }

                case SYNCHRONISATION_TYPES.DOCUMENTS: {
                    const MyOdm = elastic.restrictedOdms[this._index];
                    await this._createWorkers(metadata, backgroundToProcessData);
                    this._createUtils(MyOdm);

                    //Create new indices if necessary and create input-output index mapping
                    const outputData = await this._prepareOutputIndex(MyOdm);

                    this._reporter = setInterval(this._periodicReport.bind(this), REPORT_SECONDS * 1000);

                    //Call migrate
                    await this._prepareMigrations(MyOdm);

                    //Check which documents we have to download
                    let ids = [];
                    for (const migration of this._migrations) {
                        //Pushed one by one - spreading a large array into call arguments overflows the call stack
                        for (const id of migration.__updatedDocuments.keys()) {
                            ids.push(id);
                        }
                    }
                    ids = _.uniq(ids);

                    _checkTermination();

                    //Download and migrate already existing documents using worker threads
                    const migratedData = await this._migrateData(MyOdm, ids);
                    _checkTermination();

                    //Migrate to-be-created documents using worker threads
                    const { virtualDocuments, toDelete } = await this._migrateVirtualDocuments(MyOdm, migratedData.virtualDocuments, migratedData.toDelete);

                    await this._finalizeWorkers();

                    clearInterval(this._reporter);
                    _checkTermination();

                    //Delete old indices OR delete records
                    await this._cleanIndices(outputData, virtualDocuments, toDelete);

                    break;
                }

                case SYNCHRONISATION_TYPES.PUT: {
                    const MyOdm = elastic.restrictedOdms[this._index];
                    this._createUtils(MyOdm);

                    let myMapping = void 0;
                    let mySettings = void 0;
                    for (const migration of this._migrations) {
                        const newMapping = await migration.putMapping();
                        if (!_.isEmpty(newMapping)) {
                            if (_.isEmpty(myMapping)) {
                                myMapping = {};
                            }

                            _.mergeWith(myMapping, newMapping, (a, b) => _.isArray(b) ? b : void 0);
                        }

                        const newSettings = await migration.putSettings();
                        if (!_.isEmpty(newSettings)) {
                            if (_.isEmpty(mySettings)) {
                                mySettings = {};
                            }

                            _correctSettings(newSettings);
                            _.mergeWith(mySettings, newSettings, (a, b) => _.isArray(b) ? b : void 0);
                        }
                    }

                    if (!_.isEmpty(myMapping)) {
                        await MyOdm.putMapping(myMapping);
                    }
                    if (!_.isEmpty(mySettings)) {
                        await MyOdm.putSettings(mySettings);
                    }

                    break;
                }

                case SYNCHRONISATION_TYPES.SCRIPT: {
                    const MyOdm = elastic.restrictedOdms[this._index];
                    this._createUtils(MyOdm);

                    //Create new indices if necessary and create input-output index mapping
                    const outputData = await this._prepareOutputIndex(MyOdm);

                    this._reporter = setInterval(this._periodicReport.bind(this), REPORT_SECONDS * 1000);

                    //Compile code
                    let codeCompiled = false;
                    let updateScript = `def root = ctx._source;`;
                    for (const migration of this._migrations) {
                        await migration._runInitialize(MyOdm.alias, false);
                        const migrationScript = migration.__scriptCache;

                        if (!_.isEmpty(migrationScript)) {
                            updateScript += migrationScript;
                            codeCompiled = true;
                        }
                    }

                    //Run task - never rerun a failed one, the documents it has already updated would get the script applied twice
                    let task = void 0;
                    if (outputData.isNewIndex) {
                        //We need to make reindex
                        const myUpdateScript = (codeCompiled) ? `${updateScript} ctx._version++;` : void 0;
                        task = await MyOdm.reindex(outputData.outputIndex, myUpdateScript, await MyOdm._getBulkSize(), false);

                    } else if (codeCompiled) {
                        //Just make updateByQuery
                        task = await MyOdm.updateByQuery({
                            query: {
                                match_all: {}
                            },
                            script: {
                                source: updateScript,
                                lang: `painless`
                            }
                        }, await MyOdm._getBulkSize(), false);
                    }

                    if (task) {
                        await _waitForTask(MyOdm, task.task);
                    }

                    clearInterval(this._reporter);
                    _checkTermination();

                    //Delete old indices
                    await this._cleanIndices(outputData);

                    break;
                }
            }

            await elastic.closeIndices(this);

        } catch (e) {
            if (isTerminated) {
                //Stopped because another node failed - that node reports the cause
                logger.info(`Node with migration(s) [${this._migrations.map((migration) => migration.version).join(`, `)}] settled.`);
            } else {
                logger.fatal(`Error in node with migration(s) [${this._migrations.map((migration) => migration.version).join(`, `)}].`);
                logger.fatal(e);
            }
            throw e;
        }

        const end = process.hrtime(start);
        if (isTerminated) {
            logger.info(`Node with migration(s) [${this._migrations.map((migration) => migration.version).join(`, `)}] settled.`);
        } else {
            logger.info(`Finished node with migration(s) [${this._migrations.map((migration) => migration.version).join(`, `)}] in ${utils.formatHRTime(end)} s.`);
        }

        return this._migrations.map((migration) => migration.__finalMigrationData);
    }

    /**
     * Creates and initializes worker threads
     * @param metadata {import('./Migrate.js').MigrationMetadata}
     * @param backgroundToProcessData {Array<Array<*>>}
     * @returns {Promise<void>}
     */
    async _createWorkers(metadata, backgroundToProcessData) {
        const [physicalWorkerCount, concurrency] = await this._getWorkerThreadCount();
        this._workerCount = (physicalWorkerCount * concurrency);

        const allIndices = _.compact(_.uniq([...this._inputIndices, ...this._outputIndices]));
        for (const index of allIndices) {
            await optimizations.initialSampling(elastic.odms[index]);
        }

        if (this._index) {
            this._initialIndexDocuments = optimizations.getDocumentCounts()[elastic.odms[this._index].alias];
            this._workersProcessedDocuments = _.times(this._workerCount, _.constant(0));
        }

        for (let workerIndex = 0; workerIndex < physicalWorkerCount; workerIndex++) {
            const worker = new Worker(path.join(import.meta.dirname, `worker.js`), {
                argv: process.argv.slice(2),
                workerData: {
                    tenant: metadata.tenant,
                    esHost: metadata.esHost,
                    indicesInfo: metadata.indicesInfo,
                    migrationPath: metadata.migrationPath,
                    migrationsConfig: metadata.migrationsConfig,
                    elasticsearchConfig: metadata.elasticsearchConfig,
                    options: metadata.options,
                    physicalWorkerIndex: workerIndex,
                    concurrency: concurrency,
                    workerCount: this._workerCount
                }
            });
            utils.promisifyThreadCommunication(worker, async (message) => {
                try {
                    switch (message.type) {
                        case `__done`: {
                            worker._activePromises.get(message.promiseIndex).resolve(message.returnValue ?? {});
                            break;
                        }
                        case `__error`: {
                            try {
                                worker._activePromises.get(message.promiseIndex).reject(message.error);
                            } catch (err) {
                                throw Error(message.error, { cause: err });
                            }
                            break;
                        }
                        case `__userCall`: {
                            const responseData = await this._migrations[message.migrationIndex][message.functionName](message.data);
                            worker.postMessage({ type: `__done`, promiseIndex: message.promiseIndex, returnValue: responseData });
                            break;
                        }
                        case `__generateIDs`: {
                            const responseData = await this._generateIDs(message.persistent, message.migrationIndex, message.alias, message.workerIndex, message.count, message.functionName);
                            worker.postMessage({ type: `__done`, promiseIndex: message.promiseIndex, returnValue: responseData });
                            break;
                        }
                        case `__report`: {
                            const processedDocuments = message.returnValue;
                            if (!_.isNil(processedDocuments) && this._workersProcessedDocuments) {
                                this._workersProcessedDocuments[message.workerIndex] = processedDocuments;
                            }
                            break;
                        }
                        default: {
                            const errorMessage = `Unexpected worker message '${message?.type}'`;
                            try {
                                worker._activePromises.get(message.promiseIndex).reject(errorMessage);
                            } catch (err) {
                                throw Error(errorMessage, { cause: err });
                            }
                        }
                    }
                } catch (err) {
                    _sendAndExit({
                        type: `__error`,
                        returnValue: {
                            message: err.toString()
                        }
                    }, 4);
                }
            });

            worker.on(`error`, (err) => {
                _sendAndExit({
                    type: `__error`,
                    returnValue: {
                        message: err.toString()
                    }
                }, 3);
            });

            this._workers.push(worker);
        }

        const migrations = this._migrations.map((migration) => {
            return {
                filepath: migration.__filepath,
                classIndex: migration.__classIndex,
                version: migration.version,
                versionNumbers: migration._versionNumbers,
            };
        });

        await Promise.all(
            this._workers.map((worker) => worker._sendMessage({
                type: `__initialize`,
                data: {
                    migrations,
                    index: this._index,
                    backgroundToProcessData: backgroundToProcessData,
                    averageDocumentSizes: optimizations.getAverageDocumentSizes(),
                    documentCounts: optimizations.getDocumentCounts(),
                    restrictions: optimizations.getRestrictions()
                }
            }))
        );

        logger.info(`Started ${this._workerCount} worker(s) (${physicalWorkerCount} thread(s) x ${concurrency} concurrency) for node with migration(s) [${this._migrations.map((migration) => migration.version).join(`, `)}].`);
    }

    /**
     * Creates migration util functions
     * @param MyOdm {OdmClass=}
     */
    _createUtils(MyOdm = void 0) {
        for (let migrationIndex = 0; migrationIndex <  this._migrations.length; migrationIndex++) {
            const myMigration = this._migrations[migrationIndex];
            myMigration.UTILS = {};

            myMigration.UTILS.workerIndex = -1;
            myMigration.UTILS.workerCount = this._workerCount;

            myMigration.UTILS.BulkArray = elastic.BulkArray;
            /**
             * Note function. Used message will be shown to the user at the end
             * @param message {string} Message to be shown
             */
            myMigration.UTILS.note = (message) => {
                if (!MESSAGES[myMigration._versionNumbers]) {
                    MESSAGES[myMigration._versionNumbers] = {
                        version: myMigration.version,
                        messages: []
                    };
                }

                MESSAGES[myMigration._versionNumbers].messages.push(message);
            };

            if ((myMigration._info.type === SYNCHRONISATION_TYPES.SERIAL) || (myMigration._info.type === SYNCHRONISATION_TYPES.INDICES) || (myMigration._info.type === SYNCHRONISATION_TYPES.BULK) || (myMigration._info.type === SYNCHRONISATION_TYPES.DOCUMENTS)) {
                /**
                 * Calls the given migration method in every worker and collects the results
                 * @param func {Function} Migration method to be called in the worker context
                 * @param data {*=} Data passed to the method
                 * @returns {Promise<Array<*>>} Results of all the workers
                 */
                myMigration.UTILS.postWorkers = async (func, data = void 0) => {
                    if (_.isNil(func) || !_.isFunction(func) || _.isNil(myMigration[func.name])) {
                        throw Error(`'${myMigration.version}': You have to specify the function to be called from workers context.`);
                    }

                    const threadResults = await Promise.all(
                        this._workers.map((worker) => worker._sendMessage({
                            type: `__userCall`,
                            migrationIndex: migrationIndex,
                            functionName: func.name,
                            data: data
                        }))
                    );

                    const finalResults = [];
                    threadResults.forEach((threadResult) => finalResults.push(...threadResult));
                    return finalResults;
                };
            }

            /**
             * Generates given number of IDs for given ODM
             * @param ODM {OdmClass}
             * @param count {number}
             * @param func {Function=}
             * @returns {Promise<Array<string>>}
             */
            myMigration.UTILS.generateOdmIDs = async (ODM, count, func = void 0) => {
                if (_.isNil(ODM) || _.isNil(ODM.alias)) {
                    throw Error(`'${myMigration.version}': Incorrect ODM model specified.`);
                } else if (!_.isInteger(count) || count <= 0) {
                    throw Error(`'${myMigration.version}': Incorrect count specified when generating new IDs.`);
                } else if (!_.isNil(func) && (!_.isFunction(func) || _.isNil(myMigration[func.name]))) {
                    throw Error(`'${myMigration.version}': Specified ID generation function not found.`);
                }

                return this._generateIDs(false, migrationIndex, ODM.alias, -1, count, func?.name);
            };

            if (MyOdm) {
                /**
                 * Generates given number of IDs
                 * @param count {number}
                 * @param func {Function=}
                 * @returns {Promise<Array<string>>}
                 */
                myMigration.UTILS.generateIDs = async (count, func = void 0) => {
                    if (!_.isInteger(count) || count <= 0) {
                        throw Error(`'${myMigration.version}': Incorrect count specified when generating new IDs.`);
                    } else if (!_.isNil(func) && (!_.isFunction(func) || _.isNil(myMigration[func.name]))) {
                        throw Error(`'${myMigration.version}': Specified ID generation function not found.`);
                    }

                    return this._generateIDs(true, migrationIndex, MyOdm.alias, -1, count, func?.name);
                };
            }

            if (myMigration._info.type === SYNCHRONISATION_TYPES.BULK || myMigration._info.type === SYNCHRONISATION_TYPES.DOCUMENTS) {
                /**
                 * Creates a new document, if ID is specified, it must not exist yet
                 * @param source {Record<string, *>} Document object
                 * @param id {string=} Optional ID
                 */
                myMigration.UTILS.createDocument = (source, id = void 0) => {
                    if (_.isNil(source) || !_.isObject(source) || _.isFunction(source)) {
                        throw Error(`'${myMigration.version}': Source of the new document in 'createDocument' function has to be an object.`);
                    } else if (!_.isNil(id) && !_.isString(id)) {
                        throw Error(`'${myMigration.version}': ID of the new document in 'createDocument' function has to be a string.`);
                    }

                    myMigration.__createdDocuments.push({ source, id, isForced: false });
                };
                /**
                 * Creates a new document, Rewrites the original one, when exists
                 * @param source {Record<string, *>} Document object
                 * @param id {string} Document ID
                 */
                myMigration.UTILS.forceCreateDocument = (source, id) => {
                    if (_.isNil(source) || !_.isObject(source) || _.isFunction(source)) {
                        throw Error(`'${myMigration.version}': Source of the new document in 'forceCreateDocument' function has to be an object.`);
                    } else if (_.isNil(id) || !_.isString(id)) {
                        throw Error(`'${myMigration.version}': You have to specify the document ID for 'forceCreateDocument' function.`);
                    } else if (myMigration.__isInitialized) {
                        throw Error(`'${myMigration.version}': Function 'forceCreateDocument' can be used only in 'beforeAll' function.`);
                    }

                    if (myMigration.__updatedDocuments.has(id)) {
                        throw Error(`'${myMigration.version}': You have specified multiple 'forceCreateDocument' functions for the document: '${id}'`);
                    } else {
                        myMigration.__createdDocuments.push({ source, id, isForced: true });
                        myMigration.__updatedDocuments.set(id, { functionName: myMigration.__internalDeleteDocument.name, fallbackSource: void 0, isUsed: false, isForced: true });
                    }
                };
            }

            if (myMigration._info.type === SYNCHRONISATION_TYPES.DOCUMENTS) {

                /**
                 * Updates existing document, may create new document when not exist
                 * @param func {Function} Update function
                 * @param fallbackSource {Record<string, *> | undefined} Optional document object; when specified and document not exists yet, it will be used to create a anew one
                 * @param id {string} Document ID
                 */
                myMigration.UTILS.updateDocument = (func, fallbackSource = void 0, id) => {
                    if (_.isNil(func) || !_.isFunction(func) || _.isNil(myMigration[func.name])) {
                        throw Error(`'${myMigration.version}': You have to point to the update method for 'updateDocument' function.`);
                    } else if (_.isNil(id) || !_.isString(id)) {
                        throw Error(`'${myMigration.version}': You have to specify the document ID for 'updateDocument' function.`);
                    } else if (fallbackSource && !_.isObject(fallbackSource) || _.isFunction(fallbackSource)) {
                        throw Error(`'${myMigration.version}': Fallback source has to be a nil value or an object in 'updateDocument' function.`);
                    } else if (myMigration.__isInitialized) {
                        throw Error(`'${myMigration.version}': Function 'updateDocument' can be used only in 'beforeAll' function.`);
                    }

                    if (myMigration.__updatedDocuments.has(id)) {
                        throw Error(`'${myMigration.version}': You have specified multiple 'updateDocument' functions for the document: '${id}'`);
                    } else {
                        myMigration.__updatedDocuments.set(id, { functionName: func.name, fallbackSource, isUsed: false, isForced: false });
                    }
                };
            }

            Object.freeze(myMigration.UTILS);
        }
    }

    /**
     * Calls initialize function for all of the migrations
     * Also sends the update data to the workers
     * @param MyOdm {OdmClass}
     * @returns {Promise<void>}
     */
    async _prepareMigrations(MyOdm) {
        for (const migration of this._migrations) {
            await migration._runInitialize(MyOdm.alias, true);
        }

        //Check if we have to update some documents
        const migrationsData = [];
        for (const migration of this._migrations) {
            migrationsData.push({
                updatedDocuments: migration.__updatedDocuments,
                scriptCache: migration.__scriptCache
            });
        }

        await Promise.all(
            this._workers.map((myWorker) => myWorker._sendMessage({
                type: `__setUpdateFunctions`,
                data: migrationsData
            }))
        );
    }

    /**
     * Migrates all existing data using worker threads
     * @param MyOdm {OdmClass}
     * @param ids {Array<string>=}
     * @returns {Promise<{ toDelete: Map<string, Set<number>>, virtualDocuments: VirtualDocuments }>}
     */
    async _migrateData(MyOdm, ids = void 0) {
        if (ids && ids.length === 0) {
            return {
                virtualDocuments: {},
                toDelete: new Map()
            };

        } else {
            const pitID = await MyOdm.openPIT();
            const threadResults = await Promise.all(
                this._workers.map((myWorker) => myWorker._sendMessage({
                    type: `__migrateExistingDocuments`,
                    data: {
                        ids: ids,
                        pitID: pitID
                    }
                }))
            );
            const finalResults = [];
            threadResults.forEach((threadResult) => finalResults.push(...threadResult));

            //Close the original PIT ID as well as every new one ES handed out to the workers while paging
            const pitIDs = new Set([pitID]);
            finalResults.forEach((finalResult) => finalResult.pitIDs.forEach((workerPitID) => pitIDs.add(workerPitID)));
            for (const myPitID of pitIDs) {
                await MyOdm.closePIT(myPitID);
            }

            //Update virtualDocuments and toDelete
            const virtualDocuments = _mixCreatedDocuments(finalResults);
            const toDelete = _mixDeletedDocuments(finalResults, virtualDocuments);

            return { virtualDocuments, toDelete };
        }
    }

    /**
     * Finalizes migrations one-by-one and migrates virtual (not yet existing) documents
     * @param MyOdm {OdmClass}
     * @param virtualDocuments {VirtualDocuments}
     * @param toDelete {Map<string, Set<number>>}
     * @returns {Promise<{virtualDocuments: VirtualDocuments, toDelete: Map<string, Set<number>>}>} Final virtual documents and documents to be deleted, as updated by the worker thread
     */
    async _migrateVirtualDocuments(MyOdm, virtualDocuments, toDelete) {
        //Migrate virtual (not yet saved) documents
        for (let migrationIndex = 0; migrationIndex < this._migrations.length; migrationIndex++) {
            //Go through all migrations one-by-one
            const migration = this._migrations[migrationIndex];

            _checkTermination();

            //Finalize  migration
            await migration._runFinalize();

            //Then get data from the worker threads
            const threadResults = await Promise.all(
                this._workers.map((myWorker) => myWorker._sendMessage({
                    type: `__finalizeMigration`,
                    data: {
                        migrationIndex: migrationIndex
                    }
                }))
            );
            const finalResults = [];
            threadResults.forEach((threadResult) => finalResults.push(...threadResult));
            for (const finalResult of finalResults) {
                finalResult.usedUpdateIDs.forEach((updatedID) => {
                    const usedUpdate = migration.__updatedDocuments.get(updatedID);
                    usedUpdate.isUsed = true;
                });

                for (const newDocument of finalResult.newDocuments) {
                    migration.__createdDocuments.push(newDocument);
                }
            }

            const notUsedUpdatesIDs = [];
            for (const [id, updateData] of migration.__updatedDocuments) {
                if (!updateData.isUsed && !!updateData.fallbackSource) {
                    //When fallback is available, create request to create a new document
                    migration.UTILS.createDocument(updateData.fallbackSource, id);

                } else if (!updateData.isUsed && !updateData.isForced && !updateData.fallbackSource) {
                    //Check not used update functions
                    notUsedUpdatesIDs.push(id);
                }
            }
            if (notUsedUpdatesIDs.length > 0) {
                logger.warn(`'${migration.version}': Following document IDs were not presented to be updated by specified update function: ${ notUsedUpdatesIDs.join(`,`)}`);
            }

            //Now prepare all the document objects which accumulated in the migration
            for (const createDocument of migration.__createdDocuments) {
                utils.createDocument(migrationIndex, createDocument.id, createDocument.source, virtualDocuments);
            }

            //Check if new documents should be created and migrate them
            if (virtualDocuments[`${migrationIndex}`] && (virtualDocuments[`${migrationIndex}`].knownIDs.size > 0 || virtualDocuments[`${migrationIndex}`].unknownIDs.size > 0)) {
                const result = await this._workers[0]._sendMessage({
                    type: `__migrateVirtualDocuments`,
                    data: {
                        migrationIndex: migrationIndex,
                        virtualDocuments: virtualDocuments,
                        toDelete: toDelete
                    }
                });
                virtualDocuments = result.virtualDocuments;
                toDelete = result.toDelete;
            }
        }

        return { virtualDocuments, toDelete };
    }

    /**
     * Finalizes workers
     * @returns {Promise<void>}
     */
    async _finalizeWorkers() {
        const threadResults = await Promise.all(
            this._workers.map((myWorker) => myWorker._sendMessage({
                type: `__finalizeWorker`
            }))
        );

        if (this._type === SYNCHRONISATION_TYPES.BULK) {
            const threadDocumentChangesList = threadResults.map((threadResult) => threadResult.localDocumentChanges);
            const aliasData = threadDocumentChangesList.reduce((sum, threadData) => {
                for (const [alias, values] of Object.entries(threadData)) {
                    if (!sum[alias]) {
                        sum[alias] = {
                            size: 0,
                            count: 0
                        };
                    }

                    sum[alias].size += values.size;
                    sum[alias].count += values.count;
                }
                return sum;
            }, {});
            for (const [alias, values] of Object.entries(aliasData)) {
                const aliasName = elastic.aliasToName[alias];
                if (values.count > 0 && aliasName) {
                    const MyOdm = elastic.odms[aliasName];

                    const newSize = Math.max(Math.floor(values.size / values.count), 1);
                    optimizations.recalculateAverageDocumentSizes(alias, newSize, await MyOdm.count(), values.count);
                }
            }
        }

        //Merge notes
        for (const threadResult of threadResults) {
            utils.mergeNotes(MESSAGES, threadResult.messages);
        }
    }

    /**
     * Creates index mapping object
     * When reindex should be performed, it creates a new one
     * @param MyOdm {OdmClass}
     * @returns {Promise<{Odm: OdmClass, outputIndex: string, isNewIndex: boolean}>}
     */
    async _prepareOutputIndex(MyOdm) {
        let outputIndex = MyOdm.alias;
        let requiresReindex = ((this._type === SYNCHRONISATION_TYPES.BULK && ALWAYS_NEW_INDICES.bulk) ||
            (this._type === SYNCHRONISATION_TYPES.SCRIPT && ALWAYS_NEW_INDICES.script));
        if (!requiresReindex && (this._type === SYNCHRONISATION_TYPES.BULK) && (await elastic.isIndexOutdated(MyOdm))) {
            //The whole index is re-saved anyway - a new index saves the reindex of the outdated index after the run
            logger.info(`Index '${MyOdm.alias}' has been created by an older ES version, saving the documents into a new index.`);
            requiresReindex = true;
        }
        let myMapping = void 0;
        let originalSettings = void 0;
        let mySettings = void 0;

        //Check if type requires reindex, create new mapping if so
        for (const migration of this._migrations) {
            //Load just once - an index without any mapping has an empty one, reloading would drop the changes of the previous migrations
            if (_.isNil(myMapping) && (requiresReindex || migration._info.reindex || (migration._info.type === SYNCHRONISATION_TYPES.PUT))) {
                const mapping = await MyOdm.getMapping();
                myMapping = Object.values(mapping)[0].mappings;

                const settings = await MyOdm.getSettings();
                mySettings = Object.values(settings)[0].settings;
                if (!_.isNil(mySettings?.index?.soft_deletes)) {
                    //When index comes from ES7 snapshot, there will be "soft_deletes" property
                    delete mySettings.index.soft_deletes;
                }
                originalSettings = _.cloneDeep(mySettings);
            }

            if (migration._info.reindex) {
                await migration.reindex(myMapping, mySettings);
                _correctSettings(mySettings);
                requiresReindex = true;

            } else if (migration._info.type === SYNCHRONISATION_TYPES.PUT) {
                const newMapping = await migration.putMapping();
                if (!_.isEmpty(newMapping)) {
                    _.mergeWith(myMapping, newMapping, (a, b) => _.isArray(b) ? b : void 0);
                    requiresReindex = true;
                }

                const newSettings = await migration.putSettings();
                if (!_.isEmpty(newSettings)) {
                    _correctSettings(newSettings);
                    _.mergeWith(mySettings, newSettings, (a, b) => _.isArray(b) ? b : void 0);
                    requiresReindex = true;
                }
            }
        }

        if (requiresReindex) {
            const updatedSettings = _difference(mySettings, originalSettings);
            outputIndex = await elastic.safeCreateIndex(MyOdm, mySettings, updatedSettings, myMapping);
        }

        await Promise.all(
            this._workers.map((worker) => worker._sendMessage({
                type: `__setOutputIndex`,
                data: {
                    outputIndex: outputIndex
                }
            }))
        );

        return {
            Odm: MyOdm,
            outputIndex: outputIndex,
            isNewIndex: requiresReindex
        };
    }

    /**
     * Cleans indices after the migration process. Deletes old index in case of reindexing or deletes marked documents otherwise
     * @param outputData {{Odm: OdmClass, outputIndex: string, isNewIndex: boolean}}
     * @param virtualDocuments {VirtualDocuments=}
     * @param toDelete {Map<string, Set<number>>=}
     * @returns {Promise<void>}
     */
    async _cleanIndices(outputData, virtualDocuments = {}, toDelete = new Map()) {
        if (outputData.isNewIndex) {
            //For cloned indices, atomically switch alias and delete the original index
            await outputData.Odm.swapAlias(outputData.outputIndex, true);

        } else {
            const documentIDsToCheck = [...toDelete.keys()];

            //Check if marked documents are mentioned in the list of virtual documents
            const documentIDsToDelete = [];
            for (let i = documentIDsToCheck.length - 1; i >= 0; i--) {
                //Check documents from latest (so we can delete them from the list easily)
                const id = documentIDsToCheck[i];

                for (let j = this._migrations.length - 1; j >= 0; j--) {
                    //Go from the latest migration

                    const checkedIteration = virtualDocuments[`${j}`];
                    if (!checkedIteration || checkedIteration.knownIDs.size === 0) {
                        continue;
                    }

                    const existingVirtualDocument = checkedIteration.knownIDs.get(id);
                    if (existingVirtualDocument) {
                        //Document mentioned
                        if (existingVirtualDocument.isDeleted) {
                            //And marked to be deleted -> delete
                            documentIDsToDelete.push(id);
                        }
                        //Otherwise not marked -> do not delete
                        documentIDsToCheck.splice(i, 1);
                        break;
                    }
                }
            }
            //Delete not mentioned documents as well
            for (const id of documentIDsToCheck) {
                documentIDsToDelete.push(id);
            }

            if (documentIDsToDelete.length > 0) {
                //Finally delete the documents
                const deleteBulk = documentIDsToDelete.map((id) => {
                    return {
                        delete: {
                            _index: outputData.Odm.alias,
                            _id: id
                        }
                    };
                });
                await elastic.sendBulk(deleteBulk);
            }
        }
    }

    /**
     * Returns number of workers in form of an array. First number represents the worker threads to be created, the second is number of "virtual" workers per the thread.
     * User available number of workers is the multiplication of these numbers.
     * @returns {Promise<[number, number]>}
     */
    async _getWorkerThreadCount() {
        if (this._type === SYNCHRONISATION_TYPES.DOCUMENTS) {
            return [1, 1];

        } else if (this._migrations.some((myMigration) => myMigration._info.singleWorker)) {
            return [1, 1];

        } else if (_.isInteger(workerNumbers?.[0]) && _.isInteger(workerNumbers?.[1])) {
            return workerNumbers;

        } else {
            //Preprocess shards info
            const outputOdms = this._getOutputOdms();
            const catShards = await elastic.callEs(`cat.shards`, { format: `json` });

            //Find the best worker thread count for each output ODM
            let finalResult = void 0;
            for (const Odm of outputOdms) {
                const shardAllocations = [];
                let perShardWorkers = void 0;

                catShards.forEach((shard) => {
                    if (shard.index.trim().startsWith(Odm.alias) && (shard.prirep === `p`) && shard.node) {
                        const hostname = shard.node.trim();
                        shardAllocations.push(hostname);

                        let hostShardWorkers;
                        if (hostWorkers.has(hostname)) {
                            hostShardWorkers = hostWorkers.get(hostname);
                        } else {
                            //This shouldn't happen
                            hostShardWorkers = hostWorkers.get(`*default*`);
                        }

                        //Reduce the number of workers if there are more shards on the same machine
                        const hostDuplicates = shardAllocations.filter((name) => (name === hostname)).length;
                        hostShardWorkers = hostShardWorkers / hostDuplicates;

                        if (_.isNil(perShardWorkers) || (perShardWorkers > hostShardWorkers)) {
                            perShardWorkers = hostShardWorkers;
                        }
                    }
                });
                if (!perShardWorkers) {
                    //This shouldn't happen
                    shardAllocations.push(`*default*`);
                    perShardWorkers = hostWorkers.get(`*default*`);
                }

                const localHostname = os.hostname();
                const totalNodes = _.uniq(shardAllocations).length;
                const totalShards = shardAllocations.length;
                const localhostShards = shardAllocations.filter((name) => (name === localHostname)).length;
                const localhostProportion = localhostShards / totalShards;
                const workerConcurrency = (_.isInteger(workerNumbers?.[1])) ? workerNumbers[1] : PROCESS.workerThreadConcurrency;

                const targetWorkers = (perShardWorkers * totalShards) / (totalNodes ** PROCESS.nodesLoadExponent);
                const ramLimit = Math.floor(os.totalmem() / (PROCESS.ramPerWorkerGiB * 1024 * 1024 * 1024));
                const optimalWorkers = (_.isInteger(workerNumbers?.[0])) ? workerNumbers[0] : Math.max(1, Math.min(targetWorkers, os.cpus().length, ramLimit));

                let currentPhysicalWorkers = Math.max(1, Math.floor(optimalWorkers / workerConcurrency));
                let totalLoad = this._computeLocalhostLoad(currentPhysicalWorkers, workerConcurrency, localhostProportion);
                while (totalLoad > PROCESS.maximumTotalLoad) {
                    currentPhysicalWorkers--;
                    if (currentPhysicalWorkers <= 0) {
                        break;
                    }

                    totalLoad = this._computeLocalhostLoad(currentPhysicalWorkers, workerConcurrency, localhostProportion);
                }
                logger.info(`Worker count for '${Odm.alias}': ${totalShards} primary shard(s) on ${totalNodes} ES node(s), ES target ${targetWorkers.toFixed(2)} worker(s), ${os.cpus().length} CPU(s), RAM limit ${ramLimit} worker(s), local load ${totalLoad.toFixed(2)} -> ${currentPhysicalWorkers} thread(s) x ${workerConcurrency} concurrency.`);

                if ((currentPhysicalWorkers > 0) && ((!finalResult) || (finalResult[0] > currentPhysicalWorkers))) {
                    finalResult = [currentPhysicalWorkers, workerConcurrency];
                }
            }

            if (!finalResult) {
                finalResult = [(_.isInteger(workerNumbers?.[0])) ? workerNumbers[0] : 1, (_.isInteger(workerNumbers?.[1])) ? workerNumbers[1] : 1];
            }

            return finalResult;
        }
    }

    /**
     * Computes expected localhost load from ES (if applicable) and from workers, result ranges in (0;2>
     * @param physicalWorkers {number}
     * @param concurrency {number}
     * @param localhostProportion {number}
     * @returns {number}
     */
    _computeLocalhostLoad(physicalWorkers, concurrency, localhostProportion) {
        const workerLoad = physicalWorkers / os.cpus().length;

        let esLoad = 0;
        if (localhostProportion > 0) {
            const workersPerLocalhost = physicalWorkers * concurrency * localhostProportion;
            esLoad = (workersPerLocalhost / PROCESS.workersPerESThread) / (os.cpus().length ** (1 - PROCESS.hostLoadExponent));
        }

        return esLoad + workerLoad;
    }

    /**
     * Returns all output ODMs including main index
     * @returns {Array<OdmClass>}
     */
    _getOutputOdms() {
        const outputOdms = new Set();
        for (const migration of this._migrations) {
            migration._info.outputIndices.forEach((indexName) => {
                outputOdms.add(elastic.odms[indexName]);
            });
        }
        if (this._index) {
            outputOdms.add(elastic.odms[this._index]);
        }

        return [...outputOdms];
    }

    /**
     * Logs periodic process report
     */
    _periodicReport() {
        if (isTerminated) {
            logger.info(`Waiting for node with migration(s) [${this._migrations.map((migration) => migration.version).join(`, `)}] to settle...`);

        } else if (this._type === SYNCHRONISATION_TYPES.BULK) {
            const percents = ((_.sum(this._workersProcessedDocuments) / (this._initialIndexDocuments + 1)) * 100).toFixed(2);
            logger.info(`Processing node with migration(s) [${this._migrations.map((migration) => migration.version).join(`, `)}]: ~${percents} %`);

        } else {
            logger.info(`Processing node with migration(s) [${this._migrations.map((migration) => migration.version).join(`, `)}]...`);
        }
    }

    /**
     * Internal function to safely generate document IDs
     * @param persistent {boolean} Remember all the generated IDs, or only the last batch?
     * @param migrationIndex {number}
     * @param alias {string}
     * @param workerIndex {number}
     * @param count {number}
     * @param funcName {string=}
     * @returns {Promise<Array<string>>}
     */
    async _generateIDs(persistent, migrationIndex, alias, workerIndex, count, funcName) {
        try {
            while (this._generatedIDsMutexes.has(alias)) {
                await new Promise((resolve) => setImmediate(resolve));    //yield
            }
            this._generatedIDsMutexes.add(alias);

            let aliasMap = this._generatedIDs.get(alias);
            if (!aliasMap) {
                aliasMap = new Map();

                if (persistent) {
                    aliasMap.set(-1, new Set());
                } else {
                    for (let workerIndex = -1; workerIndex < this._workerCount; workerIndex++) {
                        aliasMap.set(workerIndex, new Set());
                    }
                }

                this._generatedIDs.set(alias, aliasMap);
            }

            const indexName = elastic.aliasToName[alias];
            const ODM = elastic.odms[indexName];

            const totalSet = new Set();
            let topRetryCounter = 0;
            do {
                if (topRetryCounter++ > (2 * count + 10)) {
                    throw Error(`'${this._migrations[migrationIndex].version}': Specified ID generation function '${funcName}' returns the same IDs.`);
                }

                const toFill = count - totalSet.size;
                const workingSet = new Set();
                let downRetryCounter = 0;
                while (workingSet.size < toFill) {
                    if (downRetryCounter++ > (2 * toFill + 10)) {
                        throw Error(`'${this._migrations[migrationIndex].version}': Specified ID generation function '${funcName}' returns the same IDs.`);
                    }

                    const newID = (funcName) ?
                        await this._migrations[migrationIndex][funcName]() :
                        uuid();

                    let isIncluded = false;
                    for (const existingIDs of aliasMap.values()) {
                        if (existingIDs.has(newID)) {
                            isIncluded = true;
                            break;
                        }
                    }

                    if (!isIncluded) {
                        workingSet.add(newID);
                    }
                }

                const idsArray = [...workingSet];
                const existArray = await ODM.exists(idsArray);
                for (let i = 0; i < existArray.length; i++) {
                    if (!existArray[i]) {
                        totalSet.add(idsArray[i]);
                    }
                }
            } while (totalSet.size < count);

            if (persistent) {
                aliasMap.set(-1, new Set([...aliasMap.get(-1), ...totalSet]));
            } else {
                aliasMap.set(workerIndex, totalSet);
            }

            return [...totalSet];

        } finally {
            this._generatedIDsMutexes.delete(alias);
        }
    }
}

/**
 * Stops a terminated node - the run is failing and will be restored, the node must not continue to alter any data
 */
function _checkTermination() {
    if (isTerminated) {
        throw Error(`Node has been terminated.`);
    }
}

/**
 * Sends the final message to the background and exits the process once the message has been handed over
 * Exiting right after "process.send" could drop the message, the background would then never learn the result
 * @param message {{type: string, returnValue: *}} Final message
 * @param exitCode {number} Process exit code
 */
function _sendAndExit(message, exitCode) {
    process.send(message, () => process.exit(exitCode));
}

/**
 * Waits for single task to finish, throws when the task fails or is canceled (a failed task is thrown as a response error carrying the task error as its body)
 * @param MyOdm {OdmClass} ODM of the node main index
 * @param taskId {string}
 * @returns {Promise<void>}
 */
async function _waitForTask(MyOdm, taskId) {
    const taskStatus = await MyOdm.waitForTask(taskId, CHECK_INTERVALS.task / 1000);

    if (!_.isEmpty(taskStatus.response?.failures)) {
        //Failures
        throw new elastic._esErrors.ResponseError({
            body: taskStatus.response
        });
    } else if (!_.isNil(taskStatus.response?.canceled)) {
        //Canceled task has not processed all the documents
        throw Error(`Task '${taskId}' over index '${MyOdm.alias}' has been canceled: ${taskStatus.response.canceled}`);
    }
}

/**
 * If enabled in config, this moves all object properties into nested "index" object
 * @param settings {Record<string, *>}
 */
function _correctSettings(settings) {
    if (CORRECT_SETTINGS) {
        Object.keys(settings).forEach((key) => {
            if (key !== `index`) {
                if (_.isNil(settings[`index`])) {
                    settings[`index`] = {};
                }

                settings[`index`][key] = settings[key];
                delete settings[key];
            }
        });
    }
}

/**
 * Finds and returns alters in object
 * @param newObj {Record<string, *>}
 * @param origObj {Record<string, *>}
 * @returns {Record<string, *>}
 */
function _difference(newObj, origObj) {
    /**
     * Recursively collects the values of the new object that differ from the original one
     * @param newObj {Record<string, *>}
     * @param origObj {Record<string, *>}
     * @returns {Record<string, *>}
     */
    function changes(newObj, origObj) {
        return _.transform(newObj, function (result, value, key) {
            if (!_.isEqual(value, origObj[key])) {
                if (_.isArray(origObj[key])) {
                    result[key] = value;
                } else {
                    result[key] = (_.isObject(value) && _.isObject(origObj[key])) ? changes(value, origObj[key]) : value;
                }
            }
        });
    }
    return changes(newObj, origObj);
}

/**
 * Mixes data about to-be-created documents from multiple workers into a single structure
 * @param threadResults {Array<{toDelete: Map<string, Set<number>>, virtualDocuments: VirtualDocuments}>}
 * @returns {VirtualDocuments}
 */
function _mixCreatedDocuments(threadResults) {
    if (_.isEmpty(threadResults)) {
        return {};
    }

    //virtualDocuments are cloned from worker threads, so we can mutate them freely
    const virtualDocumentsList = threadResults.map((threadResult) => threadResult.virtualDocuments);
    const virtualDocuments = virtualDocumentsList[0];
    for (let i = 1; i < virtualDocumentsList.length; i++) {
        const newVirtualDocuments = virtualDocumentsList[i];

        const newMigrationKeys = Object.keys(newVirtualDocuments);
        for (const newMigrationKey of newMigrationKeys) {
            let iterationCache = virtualDocuments[newMigrationKey];
            if (!iterationCache) {
                iterationCache = { knownIDs: new Map(), unknownIDs: new Set() };
                virtualDocuments[newMigrationKey] = iterationCache;
            }

            for (const newDocumentData of newVirtualDocuments[newMigrationKey].unknownIDs) {
                iterationCache.unknownIDs.add(newDocumentData);
            }

            for (const [id, newDocumentData] of newVirtualDocuments[newMigrationKey].knownIDs) {
                if (iterationCache.knownIDs.has(id)) {
                    throw Error(`Creation of document with ID '${id}' has been already declared in the same migration.`);
                }

                iterationCache.knownIDs.set(id, newDocumentData);
            }
        }
    }

    return virtualDocuments;
}

/**
 * Mixes data about to-be-deleted documents from multiple workers into a single structure
 * @param threadResults {Array<{toDelete: Map<string, Set<number>>, virtualDocuments: VirtualDocuments}>}
 * @param virtualDocuments {VirtualDocuments}
 * @returns {Map<string, Set<number>>}
 */
function _mixDeletedDocuments(threadResults, virtualDocuments) {
    if (_.isEmpty(threadResults)) {
        return new Map();
    }

    //toDelete are cloned from worker threads, so we can mutate them freely
    const toDeleteList = threadResults.map((threadResult) => threadResult.toDelete);
    const toDelete = toDeleteList[0];
    for (let i = 1; i < toDeleteList.length; i++) {
        for (const [id, iSet] of toDeleteList[i]) {
            for (const i of iSet) {
                utils.deleteDocument(i, id, virtualDocuments, toDelete);
            }
        }
    }

    return toDelete;
}
