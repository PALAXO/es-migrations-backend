import _ from 'lodash';
import { registerHooks } from 'module';
import { parentPort, workerData } from 'node:worker_threads';
import path from 'path';
import { pathToFileURL } from 'url';

import elastic from './elastic.js';
import logger from './logger.js';
import optimizations from './optimizations.js';
import utils from './utils.js';
import nconf from '../config/config.js';
import { SYNCHRONISATION_TYPES } from './synchronisationTypes.js';

/** @type {number} */
const REPORT_SECONDS = nconf.get(`options:reportSeconds`);
/** @type {number} Default "index.max_result_window", ES rejects an "ids" query with more IDs */
const MAX_IDS_PER_QUERY = 10000;

/** @typedef {import('./Migration.js').default & import('./Migration.js').MigrationInternals} Migration */
/** @typedef {typeof import('./Migration.js').default} MigrationClass */
/** @typedef {import('./utils.js').VirtualDocuments} VirtualDocuments */
/** @typedef {import('./utils.js').NoteMessages} NoteMessages */
/** @typedef {import('./elastic.js').OdmClass} OdmClass */
/**
 * Document as ES returns it in a search hit
 * @typedef {{_id: string, _index: string, _source: Record<string, *>, _version?: number, _seq_no?: number, _primary_term?: number}} EsHit
 */

/** @type {NoteMessages} */
const MESSAGES = {};

/** @type {boolean} */
let isTerminated = false;

/** @type {Array<MigrationWorker>} */
let migrationWorkers;

utils.promisifyThreadCommunication(parentPort, async (message) => {
    try {
        let sendResponse = false;
        let responseData = void 0;
        let exit = false;
        switch (message.type) {
            case `__initialize`: {
                if (workerData.migrationsConfig) {
                    logger.setLoggerConfig(workerData.migrationsConfig, workerData.options?.loggerUid);
                }

                await elastic.createElastic(workerData.tenant, workerData.esHost, workerData.indicesInfo, workerData.elasticsearchConfig, workerData.options?.loggerUid);
                optimizations.setRestrictions(message.data.restrictions);
                optimizations.setDocumentCounts(message.data.documentCounts);
                optimizations.setAverageDocumentSizes(message.data.averageDocumentSizes);

                const checkPath = pathToFileURL(workerData.migrationPath).toString();
                registerHooks({
                    resolve: (specifier, context, nextResolve) => {
                        const autoPath = nextResolve(specifier, context);
                        if (autoPath?.url === checkPath) {
                            autoPath.url = pathToFileURL(path.join(import.meta.dirname, `Migration.js`)).toString();
                        }

                        return autoPath;
                    }
                });

                migrationWorkers = [];
                for (let i = 0; i < workerData.concurrency; i++) {
                    const workerIndex = (workerData.physicalWorkerIndex * workerData.concurrency) + i;

                    //Fill constructors
                    for (let migrationIndex = 0; migrationIndex < message.data.migrations.length; migrationIndex++) {
                        const migrationData = message.data.migrations[migrationIndex];
                        const migrationImport = (await import(pathToFileURL(migrationData.filepath))).default;
                        migrationData.Constructor = _.castArray(migrationImport)[migrationData.classIndex];
                    }

                    migrationWorkers.push(new MigrationWorker(message.data, workerIndex));
                }
                sendResponse = true;
                break;

            }
            case `__setOutputIndex`: {
                await Promise.all(migrationWorkers.map((myWorker) => myWorker.setOutputIndex(message.data)));
                sendResponse = true;
                break;

            }
            case `__setUpdateFunctions`: {
                await Promise.all(migrationWorkers.map((myWorker) => myWorker.setUpdateFunctions(message.data)));
                sendResponse = true;
                break;

            }
            case `__migrateExistingDocuments`: {
                responseData = await Promise.all(migrationWorkers.map((myWorker) => myWorker.migrateExistingDocuments(message.data)));
                sendResponse = true;
                break;

            }
            case `__migrateVirtualDocuments`: {
                responseData = await migrationWorkers[0].migrateVirtualDocuments(message.data);
                sendResponse = true;
                break;

            }
            case `__finalizeMigration`: {
                responseData = await Promise.all(migrationWorkers.map((myWorker) => myWorker.finalizeMigration(message.data)));
                sendResponse = true;
                break;

            }
            case `__finalizeWorker`: {
                responseData = await migrationWorkers[0].finalizeWorker();
                sendResponse = true;
                exit = true;
                break;

            }
            case `__userCall`: {
                responseData = await Promise.all(migrationWorkers.map((myWorker) => myWorker._migrations[message.migrationIndex][message.functionName](message.data)));
                sendResponse = true;
                break;

            }

            case `__done`: {
                parentPort._activePromises.get(message.promiseIndex).resolve(message.returnValue);
                break;
            }

            case `__error`: {
                try {
                    parentPort._activePromises.get(message.promiseIndex).reject(message.error);
                } catch (err) {
                    throw Error(message.error, { cause: err });
                }
                break;
            }
            case `__terminate`: {
                isTerminated = true;
                break;

            }

            default: {
                throw Error(`Unknown message type '${message?.type}'`);
            }
        }

        if (sendResponse) {
            parentPort.postMessage({ type: `__done`, promiseIndex: message.promiseIndex, returnValue: responseData });
        }

        if (exit) {
            process.exit(0);
        }
    } catch (e) {
        parentPort.postMessage({
            type: `__error`,
            error: e,
            promiseIndex: message.promiseIndex
        });
    }
});

class MigrationWorker {
    /**
     * @param data {{migrations: Array<{Constructor: MigrationClass, filepath: string, classIndex: number, version: string, versionNumbers: string}>, index?: string, backgroundToProcessData: Array<Array<*>>, averageDocumentSizes: Record<string, number>, documentCounts: Record<string, number>, restrictions: import('./optimizations.js').RestrictionsCache}}
     * @param workerIndex {number}
     */
    constructor(data, workerIndex) {
        /** @type {string | undefined} */
        this.index = data.index;

        this.MyOdm = (this.index) ? elastic.restrictedOdms[data.index] : void 0;

        /** @type {string} */
        this.outputIndex = void 0;

        /** @type {number} */
        this.workerIndex = workerIndex;

        /** @type {Array<Migration>} */
        this._migrations = [];
        for (let migrationIndex = 0; migrationIndex < data.migrations.length; migrationIndex++) {
            const migrationData = data.migrations[migrationIndex];
            const myMigration = new migrationData.Constructor(migrationData.version, migrationData.versionNumbers, void 0);
            myMigration.__filepath = migrationData.filepath;
            myMigration.__classIndex = migrationData.classIndex;
            myMigration.__isInitialized = true;

            this._createUtils(myMigration, migrationIndex);

            for (let dependencyMigrationIndex = 0; dependencyMigrationIndex < myMigration._info.dependencyMigrations.length; dependencyMigrationIndex++) {
                myMigration.DEPENDENCY[myMigration._info.dependencyMigrations[dependencyMigrationIndex]] = data.backgroundToProcessData[migrationIndex][dependencyMigrationIndex];
            }
            Object.freeze(myMigration.DEPENDENCY);

            Object.freeze(myMigration.ODM);

            this._migrations.push(myMigration);
        }

        /** @type {import('./optimizations.js').RestrictionsCache} */
        //A copy - the restrictions cache is the same object and is altered in place by index changes
        this.originalRestrictions = _.cloneDeep(data.restrictions ?? {});

        /** @type {number} */
        this.processedDocuments = 0;
    }

    /**
     * Sets the output index (alias or new real index) the documents of this worker are saved into
     * @param data {{outputIndex: string}}
     * @returns {Promise<void>}
     */
    async setOutputIndex(data) {
        this.outputIndex = data.outputIndex;
    }

    /**
     * Sets update functions to this worker
     * @param data {Array<{updatedDocuments: Map<string, {functionName: string, fallbackSource: Record<string, *> | undefined, isUsed: boolean, isForced: boolean}>, scriptCache: string | undefined}>}
     * @returns {Promise<void>}
     */
    async setUpdateFunctions(data) {
        for (let i = 0; i < this._migrations.length; i++) {
            this._migrations[i].__updatedDocuments = data[i].updatedDocuments;
            this._migrations[i].__scriptCache = new Function(`doc`, data[i].scriptCache);
        }
    }

    /**
     * Migrates existing documents in the worker thread
     * @param data {{ids?: Array<string>, pitID: string}}
     * @returns {Promise<{toDelete: Map<string, Set<number>>, virtualDocuments: VirtualDocuments, pitIDs: Set<string>}>}
     */
    async migrateExistingDocuments(data) {
        /** @type {VirtualDocuments} */
        const virtualDocuments = {};
        /** @type {Map<string, Set<number>>} */
        const toDelete = new Map();
        /** @type {Set<string>} */
        const pitIDs = new Set();

        //ES rejects an "ids" query with more IDs than the max result window of the index - query them in chunks
        const queries = (data.ids) ? _.chunk(data.ids, MAX_IDS_PER_QUERY).map((ids) => ({
            ids: {
                values: ids
            }
        })) : [{
            match_all: {}
        }];

        let pitID = data.pitID;
        let nextReport = Date.now() + (400 * REPORT_SECONDS);
        for (const query of queries) {
            if (isTerminated) {
                break;
            }

            const body = {
                query: query,
                slice: (workerData.workerCount > 1) ? {
                    id: this.workerIndex,
                    max: workerData.workerCount
                } : void 0
            };

            const myBulks = this.MyOdm.bulkIterator(body, { source: true, pitId: pitID });
            for await (const bulk of myBulks) {
                if (_.isString(bulk.pitId)) {
                    //ES may hand out a new PIT ID while paging, the master has to close it; the next query continues with it
                    pitIDs.add(bulk.pitId);
                    pitID = bulk.pitId;
                }

                const toSave = await this._runMigrationsOverBulk(bulk, virtualDocuments, toDelete);
                if (toSave.length > 0) {
                    //And save result
                    const bulkSave = [];
                    toSave.forEach((document) => {
                        bulkSave.push({
                            index: {
                                _index: this.outputIndex,
                                _id: document._id,
                                version: document._version + 1,
                                version_type: `external_gte`
                            }
                        });
                        bulkSave.push(document);
                    });
                    await elastic.sendBulk(bulkSave, `Failed when re-saving existing documents`, this.MyOdm);
                    this.processedDocuments += toSave.length;
                }

                if (isTerminated) {
                    break;
                }

                if (nextReport < Date.now()) {
                    nextReport = Date.now() + (500 * REPORT_SECONDS);
                    parentPort.postMessage({
                        type: `__report`,
                        workerIndex: this.workerIndex,
                        returnValue: this.processedDocuments
                    });
                }
            }
        }

        return {
            virtualDocuments,
            toDelete,
            pitIDs
        };
    }

    /**
     * Migrates virtual (not yet existing) documents
     * @param data {{migrationIndex: number, virtualDocuments: VirtualDocuments, toDelete: Map<string, Set<number>>}}
     * @returns {Promise<{toDelete: Map<string, Set<number>>, virtualDocuments: VirtualDocuments}>}
     */
    async migrateVirtualDocuments(data) {
        const migrationIndex = data.migrationIndex;
        const virtualDocuments = data.virtualDocuments;
        const toDelete = data.toDelete;

        //Check if new documents should be created and migrate them
        if (!_.isEmpty(virtualDocuments[`${migrationIndex}`])) {
            const pseudoBulk = [...await this._prepareVirtuals(virtualDocuments[`${migrationIndex}`]?.knownIDs, virtualDocuments, migrationIndex, toDelete), ...await this._allocateVirtuals(virtualDocuments[`${migrationIndex}`]?.unknownIDs)];

            let processed = 0;
            const maxBulkSize = await this.MyOdm._getBulkSize();
            const isLastMigration = (migrationIndex === (this._migrations.length - 1));
            while (processed < pseudoBulk.length) {
                //Ensure pseudoBulk size doesn't exceed max allowed size
                const processedArray = (maxBulkSize >= pseudoBulk.length) ? pseudoBulk : pseudoBulk.slice(processed, processed + maxBulkSize);
                processed += maxBulkSize;

                const toSave = (isLastMigration) ?
                    processedArray :
                    await this._runMigrationsOverBulk(processedArray, virtualDocuments, toDelete, migrationIndex + 1);

                if (toSave.length > 0) {
                    //And save result
                    const bulkSave = [];
                    toSave.forEach((document) => {
                        bulkSave.push({
                            index: {
                                _index: this.outputIndex,
                                _id: document._id
                            }
                        });
                        bulkSave.push((isLastMigration) ? document._source : document);
                    });

                    await elastic.sendBulk(bulkSave, `Failed when saving newly created documents`, this.MyOdm);
                }
            }
        }

        //Documents of this and the previous migrations are saved - only their IDs and deletion flags are needed further, do not send their sources back
        for (let i = 0; i <= migrationIndex; i++) {
            const iteration = virtualDocuments[`${i}`];
            if (iteration) {
                for (const virtualDocument of iteration.knownIDs.values()) {
                    virtualDocument.source = void 0;
                }
                iteration.unknownIDs.clear();
            }
        }

        return {
            virtualDocuments,
            toDelete
        };
    }

    /**
     * Finalizes single migration
     * @param data {{migrationIndex: number}}
     * @returns {Promise<{newDocuments: Array<{source: Record<string, *>, id: string | undefined, isForced: boolean}>, usedUpdateIDs: Array<string>}>}
     */
    async finalizeMigration(data) {
        const usedUpdateIDs = [];
        const finalizingMigration = this._migrations[data.migrationIndex];
        for (const [id, updateData] of finalizingMigration.__updatedDocuments) {
            if (updateData.isUsed) {
                usedUpdateIDs.push(id);
            }
        }

        return {
            usedUpdateIDs: usedUpdateIDs,
            newDocuments: finalizingMigration.__createdDocuments
        };
    }

    /**
     * Finalizes worker
     * @returns {Promise<{messages: NoteMessages, localDocumentChanges: Record<string, {size: number, count: number}>}>}
     */
    async finalizeWorker() {
        const myRestrictions = optimizations.getRestrictions();
        if (this.originalRestrictions?.data && !_.isEqual(this.originalRestrictions.data, myRestrictions.data)) {
            throw Error(`Changing indices in worker threads is not supported.`);
        }

        return {
            messages: MESSAGES,
            localDocumentChanges: optimizations.getThreadDocumentChanges()
        };
    }

    //==================================================== Internal ====================================================

    /**
     * Migrates single ES bulk. Runs the beforeBulk and migrate functions for all the documents, takes care if document should be deleted, etc.
     * @param documents {Array<EsHit>} Input ES bulk
     * @param virtualDocuments {VirtualDocuments}
     * @param toDelete {Map<string, Set<number>>}
     * @param firstMigration {number=}
     * @returns {Promise<Array<Record<string, *>>>} Documents (sources with the hidden meta properties) left after all the migrations
     */
    async _runMigrationsOverBulk(documents, virtualDocuments, toDelete, firstMigration = 0) {
        //Prepare bulk in our format
        let myBulk = documents.map((document) => {
            //Shallow copy is necessary, as there may be some not-configurable values
            const myDocument = { ...document._source };
            const parsedIndex = this.MyOdm._parseIndex(document._index);
            Object.defineProperty(myDocument, `_id`, {   //Not writable until the migrations unlock it
                value: document._id,
                writable: false,
                enumerable: false,
                configurable: true
            });
            Object.defineProperty(myDocument, `_alias`, {   //Not writable
                value: parsedIndex.alias,
                writable: false,
                enumerable: false,
                configurable: true
            });
            Object.defineProperty(myDocument, `_version`, {   //Not writable
                value: document._version,
                writable: false,
                enumerable: false,
                configurable: true
            });
            Object.defineProperty(myDocument, `_seq_no`, {   //Not writable
                value: document._seq_no,
                writable: false,
                enumerable: false,
                configurable: true
            });
            Object.defineProperty(myDocument, `_primary_term`, {   //Not writable
                value: document._primary_term,
                writable: false,
                enumerable: false,
                configurable: true
            });

            return myDocument;
        });
        let newBulk = [];

        //Go through migrations
        for (let i = firstMigration; i < this._migrations.length; i++) {
            const migration = this._migrations[i];

            const runBulk = [...myBulk];
            if (!_.isEmpty(runBulk)) {
                await migration._runBeforeBulk(runBulk);
            }

            for (const myDocument of runBulk) {
                //Go through bulk and migrate

                const originalId = myDocument._id;
                Object.defineProperty(myDocument, `_id`, {
                    value: originalId,
                    writable: true,
                    enumerable: false,
                    configurable: true
                });

                await migration._runMigrate(myDocument);
                const newId = myDocument._id;

                //Now check if ID has changed
                if (originalId === newId) {
                    //No change -> pass document to the next round
                    if (i < (this._migrations.length - 1)) {
                        //The next migration must not change the ID in its beforeBulk
                        Object.defineProperty(myDocument, `_id`, {
                            value: originalId,
                            writable: false,
                            enumerable: false,
                            configurable: true
                        });
                    }
                    newBulk.push(myDocument);

                } else if (_.isNull(newId)) {
                    //Null -> delete document
                    utils.deleteDocument(i, originalId, virtualDocuments, toDelete);

                } else if (_.isUndefined(newId)) {
                    //Undefined -> delete original document and re-save with auto generated ID
                    utils.deleteDocument(i, originalId, virtualDocuments, toDelete);
                    utils.createDocument(i, void 0, myDocument, virtualDocuments);

                } else if (_.isString(newId) && !_.isEmpty(newId)) {
                    //Changed -> delete original document and re-save with new ID
                    utils.deleteDocument(i, originalId, virtualDocuments, toDelete);
                    utils.createDocument(i, newId, myDocument, virtualDocuments);

                } else {
                    throw Error(`'${migration.version}': Invalid ID specified - '${newId}'.`);
                }
            }

            //Switch arrays
            myBulk = newBulk;
            newBulk = [];
        }

        return myBulk;
    }

    /**
     * Checks which documents should be newly created, ensures they don't exist in ES yet and prepares them.
     * @param knownDocuments {VirtualDocuments[string]['knownIDs'] | undefined}
     * @param virtualDocuments {VirtualDocuments}
     * @param migrationIndex {number} Index of migration on which behalf we create the documents
     * @param toDelete {Map<string, Set<number>>}
     * @returns {Promise<Array<EsHit>>} List of prepared virtual documents, mimics ES search response
     */
    async _prepareVirtuals(knownDocuments, virtualDocuments, migrationIndex, toDelete) {
        const response = [];

        if (!knownDocuments || knownDocuments.size === 0) {
            return response;
        }

        //Check if documents don't already exist
        const toCheckDocumentIDs = [];
        for (const id of knownDocuments.keys()) {
            let isDeleted = false;
            //At first check if document wasn't already virtually created
            for (let j = migrationIndex - 1; j >= 0; j--) {
                //Check previous migrations only
                const checkedIteration = virtualDocuments[`${j}`]?.knownIDs;
                if (!checkedIteration || checkedIteration.size === 0) {
                    continue;
                }

                const existingVirtual = checkedIteration.get(id);
                if (existingVirtual) {
                    if (existingVirtual.isDeleted) {
                        //Was created but was also deleted -> that's OK
                        isDeleted = true;
                        break;
                    } else {
                        //Was created and still exists
                        throw Error(`'${this._migrations[migrationIndex].version}': Document at alias '${this.MyOdm.alias}' with ID '${id}' already exists.`);
                    }
                }
            }

            if (!isDeleted) {
                //Document not mentioned in virtuals -> check if marked on to be deleted list
                //Only a deletion by this or a previous migration frees the ID, a later migration deletes the document after this one creates it
                const deletingMigrations = toDelete.get(id);
                if (!deletingMigrations || ![...deletingMigrations].some((deletingMigration) => (deletingMigration <= migrationIndex))) {
                    //Not deleted yet -> check it
                    toCheckDocumentIDs.push(id);
                }
            }
        }

        if (toCheckDocumentIDs.length > 0) {
            //Send request to ES
            const existence = await this.MyOdm.exists(toCheckDocumentIDs);

            const alreadyExistingIDs = toCheckDocumentIDs.filter((id, index) => existence[index]);
            if (alreadyExistingIDs.length > 0) {
                //We found existing document/s
                throw Error(`'${this._migrations[migrationIndex].version}': You try to create documents which already exist in index '${this.MyOdm.alias}': ${alreadyExistingIDs.join(`,`)}`);
            }
        }

        for (const [id, preparedVirtual] of knownDocuments.entries()) {
            //Mimic ES search response
            response.push({
                _index: this.MyOdm.alias,
                _id: id,
                _version: 1,
                _source: preparedVirtual.source,
            });
        }
        return response;
    }

    /**
     * Creates an empty document in ES for virtual documents which don't specify an ID. Prepares and returns virtual documents.
     * @param unknownDocuments {VirtualDocuments[string]['unknownIDs'] | undefined}
     * @returns {Promise<Array<EsHit>>} List of prepared virtual documents, mimics ES search response
     */
    async _allocateVirtuals(unknownDocuments) {
        const response = [];

        if (!unknownDocuments || unknownDocuments.size === 0) {
            return response;
        }

        const bulkSave = [];
        const toAllocateVirtuals = [...unknownDocuments.values()];
        toAllocateVirtuals.forEach(() => {
            bulkSave.push({
                index: {
                    //Allocate in ES documents without ID (=== obtain ID)
                    _index: this.MyOdm.alias, //Send to original index intentionally
                }
            });
            bulkSave.push({});  //Send empty body intentionally
        });

        const bulkResponse = await elastic.sendBulk(bulkSave, `Failed when saving temporary documents`);
        const responseItems = bulkResponse.items;

        for (let i = 0; i < toAllocateVirtuals.length; i++) {
            const allocatedVirtual = toAllocateVirtuals[i];

            //Mimic ES search response
            response.push({
                _index: this.MyOdm.alias,
                _id: responseItems[i].index._id,
                _version: responseItems[i].index._version,
                _source: allocatedVirtual.source,
            });
        }

        return response;
    }

    /**
     * Creates migration util functions
     * @param myMigration {Migration}
     * @param migrationIndex {number}
     */
    _createUtils(myMigration, migrationIndex) {
        myMigration.UTILS = {};

        myMigration.UTILS.workerIndex = this.workerIndex;
        myMigration.UTILS.workerCount = workerData.workerCount;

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

        /**
         * Calls the given migration method in the master context
         * @param func {Function} Migration method to be called in the master context
         * @param data {*=} Data passed to the method
         * @returns {Promise<*>} Result of the method
         */
        myMigration.UTILS.postMaster = async (func, data = void 0) => {
            if (_.isNil(func) || !_.isFunction(func) || _.isNil(myMigration[func.name])) {
                throw Error(`'${myMigration.version}': You have to specify the function to be called from the master context.`);
            }

            return parentPort._sendMessage({
                type: `__userCall`,
                migrationIndex: migrationIndex,
                functionName: func.name,
                data: data
            });
        };
        /**
         * Deep clones the search body and adds the slice of this worker to it, when the node has more workers
         * @param query {Record<string, *>=} Search body; with more workers a sliced "match_all" body is returned when omitted
         * @returns {Record<string, *> | undefined} Sliced copy of the search body, an unsliced copy (or nothing when omitted) with a single worker
         */
        myMigration.UTILS.sliceQuery = (query = void 0) => {
            let myQuery = query;
            if (!_.isNil(query)) {
                myQuery = _.cloneDeep(query);
            }

            if (workerData.workerCount <= 1) {
                return myQuery;

            } else if (_.isNil(myQuery) || (_.isObject(myQuery) && _.isEmpty(myQuery))) {
                return {
                    query: {
                        match_all: {}
                    },
                    slice: {
                        id: this.workerIndex,
                        max: workerData.workerCount
                    }
                };

            } else if (_.isObject(myQuery)) {
                myQuery.slice = {
                    id: this.workerIndex,
                    max: workerData.workerCount
                };
                return myQuery;

            } else {
                throw Error(`Wrong search query has been specified.`);
            }
        };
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

            return parentPort._sendMessage({
                type: `__generateIDs`,
                persistent: false,
                migrationIndex: migrationIndex,
                alias: ODM.alias,
                workerIndex: this.workerIndex,
                count: count,
                functionName: func?.name,
            });
        };

        if (this.MyOdm) {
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

                return parentPort._sendMessage({
                    type: `__generateIDs`,
                    persistent: true,
                    migrationIndex: migrationIndex,
                    alias: this.MyOdm.alias,
                    workerIndex: this.workerIndex,
                    count: count,
                    functionName: func?.name,
                });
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
             * Not available in the worker context, always throws
             */
            myMigration.UTILS.forceCreateDocument = () => {
                throw Error(`'${myMigration.version}': Function 'forceCreateDocument' cannot be called from worker context.`);
            };
        }

        if (myMigration._info.type === SYNCHRONISATION_TYPES.DOCUMENTS) {
            /**
             * Not available in the worker context, always throws
             */
            myMigration.UTILS.updateDocument = () => {
                throw Error(`'${myMigration.version}': Function 'updateDocument' cannot be called from worker context.`);
            };
        }

        Object.freeze(myMigration.UTILS);
    }
}
