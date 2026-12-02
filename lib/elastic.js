import * as esOdm from 'es-odm';
import _  from 'lodash';

import logger from './logger.js';
import nconf from '../config/config.js';
import optimizations from './optimizations.js';

esOdm.setLoggerConfig(nconf.get(`logs:elasticsearch`));

const BLOCK_INDICES = nconf.get(`options:blockIndices`);
const REQUEST_TIMEOUT_SECONDS = nconf.get(`es:requestTimeoutSeconds`);
const PING_TIMEOUT_SECONDS = nconf.get(`es:pingTimeoutSeconds`);
const MAX_RETRIES = nconf.get(`es:maxRetries`);
const RETRIES = nconf.get(`es:retries`);
const CHECK_INTERVALS = nconf.get(`es:checkIntervals`);
const REPORT_SECONDS = nconf.get(`options:reportSeconds`);
const META_INDEX = `meta`;

let _esErrors, _indicesMap, odms, restrictedOdms, aliasToName, nameToKey, _metaOdm;

//Internal information about allowed indices
const allowedIndices = {};

/**
 * ODM class (es-odm model) of a single tenant index, with the index maximum bulk size taken from the indices info
 * @typedef {typeof esOdm.BaseModel & {_maxBulkSize?: number}} OdmClass
 */
/**
 * Configuration of a single index in the consumer's indices info
 * @typedef {{name: string, allowed?: {initial: boolean, versions?: Array<{from: string, allowed: boolean}>}, types?: {initial: boolean, versions?: Array<{from: string, types: boolean}>}, maxBulkSize?: number}} IndexInfo
 */
/**
 * The consumer's indices info (its elasticsearch/migrations/indices.js)
 * @typedef {{INDICES: Record<string, IndexInfo>}} IndicesInfo
 */
/**
 * Indices of a migration node, as the node's master process holds them
 * @typedef {{_index: string, _inputIndices: Array<string>, _outputIndices: Array<string>, _migrations: Array<import('./Migration.js').default & import('./Migration.js').MigrationInternals>}} NodeIndices
 */
/**
 * ES bulk response
 * @typedef {Awaited<ReturnType<typeof esOdm.sendBulk>>} BulkResponse
 */

/**
 * Creates elastic client and ODM models
 * @param tenant {string} Tenant
 * @param host {string} ES host
 * @param indicesInfo {IndicesInfo} Indices info map
 * @param elasticsearchConfig {Record<string, *>=}
 * @param uid {string=}
 * @returns {Promise<void>}
 */
async function createElastic(tenant, host, indicesInfo, elasticsearchConfig = void 0, uid = void 0) {
    logger.debug(`Creating ES client and ODM models...`);

    //ES client
    if (elasticsearchConfig) {
        esOdm.setLoggerConfig(elasticsearchConfig);
    }
    if (uid) {
        esOdm.setLoggerUidFunction(() => uid);
    }
    esOdm.setClient(host, {
        requestTimeoutSeconds: REQUEST_TIMEOUT_SECONDS,
        pitTimeoutSeconds: REQUEST_TIMEOUT_SECONDS * 2,
        pingTimeoutSeconds: PING_TIMEOUT_SECONDS,
        maxRetries: MAX_RETRIES
    });
    //ES 429 responses are retried by the ODM library
    esOdm.setConfiguration({
        retries: RETRIES
    });

    _esErrors = esOdm.esErrors;

    //Indices map, from all to main: <main indices> => <main indices>
    if (_.isEmpty(indicesInfo?.INDICES) || !_.isObject(indicesInfo?.INDICES)) {
        throw Error(`No indices specified.`);
    }
    _indicesMap = Object.freeze(_checkMainIndices(indicesInfo.INDICES));

    //ODM models
    const myOdms = {};
    const myRestrictedOdms = {};
    aliasToName = {};
    nameToKey = {};

    // = Create main indices
    for (const [index, indexInfo] of Object.entries(indicesInfo.INDICES)) {
        //Initial version
        const MyClass = _createClass(indexInfo.name, tenant);
        aliasToName[MyClass.alias] = index;
        if (indexInfo.maxBulkSize) {
            MyClass._maxBulkSize = indexInfo.maxBulkSize;
        }

        myOdms[index] = MyClass;
        myRestrictedOdms[index] = MyClass.immediateRefresh(false);
        allowedIndices[index] = _generateAllowedObjects(indexInfo);
        nameToKey[MyClass._name] = index;
    }

    odms = Object.freeze(myOdms);
    restrictedOdms = Object.freeze(myRestrictedOdms);
    aliasToName = Object.freeze(aliasToName);
    nameToKey = Object.freeze(nameToKey);

    //Special (internal) index for meta data
    const MetaOdm = esOdm.createClass(META_INDEX, void 0, tenant);
    if (!(await MetaOdm.indexExists())) {
        await MetaOdm.createIndex();
    }
    _metaOdm = MetaOdm;

    logger.debug(`Created ES client and ODM models.`);
}

/**
 * Creates mocked version of ODM classes
 * @param indexName {string}
 * @param tenant {string}
 * @returns {OdmClass}
 */
function _createClass(indexName, tenant) {
    return class MyClass extends esOdm.createClass(indexName, void 0, tenant) {
        //Create records
        /**
         * Creates a new index with replicas/refresh restricted, caches the requested values
         * @param body {Record<string, *>=} Optional index body
         * @param setAlias {boolean=} True (default) to set the alias to the new index
         * @param args {...*} Other es-odm arguments
         * @returns {Promise<string>} New index name
         */
        static async createIndex(body = void 0, setAlias = true, ...args) {
            if (!optimizations.isRestrictionsEnabled()) {
                return super.createIndex(...arguments);
            }

            //===== Always create real index and probably even alias =====

            let myBody = _.cloneDeep(body);
            const fields = optimizations.getRestrictionsFields();
            const cache = {};
            for (const field of fields) {
                if (!_.isNil(myBody?.settings?.[field]) && !_.isNil(myBody?.settings?.index?.[field])) {
                    throw Error(`Error when creating an index - "${field}" specified both inside and outside "index" object!`);
                }

                const emptyValue = optimizations.getRestrictionsEmptyValue(field);
                if (!_.isNil(myBody?.settings?.[field])) {
                    cache[field] = myBody.settings[field];
                    myBody.settings[field] = emptyValue;

                } else if (!_.isNil(myBody?.settings?.index?.[field])) {
                    cache[field] = myBody.settings.index[field];
                    myBody.settings.index[field] = emptyValue;

                } else {
                    //Default
                    cache[field] = null;
                    if (_.isNil(myBody)) {
                        myBody = {
                            settings: {
                                index: {
                                    [field]: emptyValue
                                }
                            }
                        };
                    } else if (_.isNil(myBody.settings)) {
                        myBody.settings = {
                            index: {
                                [field]: emptyValue
                            }
                        };
                    } else if (_.isNil(myBody.settings.index)) {
                        myBody.settings.index = {
                            [field]: emptyValue
                        };
                    } else {
                        myBody.settings.index[field] = emptyValue;
                    }
                }
            }

            const newIndex = await super.createIndex(myBody, setAlias, ...args);
            optimizations.setRestrictionsIndex(newIndex, cache);
            if (setAlias) {
                optimizations.setRestrictionsIndex(this.alias, void 0, newIndex);
            }
            return newIndex;
        }

        /**
         * Clones the index with replicas/refresh restricted, caches the requested or original values
         * @param settings {Record<string, *>=} Optional settings of the new index
         * @param args {...*} Other es-odm arguments
         * @returns {Promise<string>} New index name
         */
        static async cloneIndex(settings = void 0, ...args) {
            if (!optimizations.isRestrictionsEnabled()) {
                return super.cloneIndex(...arguments);
            }

            //===== Always create real index only =====

            let mySettings = _.cloneDeep(settings);
            const fields = optimizations.getRestrictionsFields();
            const cache = {};
            for (const field of fields) {
                if (!_.isUndefined(mySettings?.[field]) && !_.isUndefined(mySettings?.index?.[field])) {
                    throw Error(`Error when cloning an index - "${field}" specified both inside and outside "index" object!`);
                }

                //Null resets the field to its default, it is cached and released like any other value
                const emptyValue = optimizations.getRestrictionsEmptyValue(field);
                if (!_.isUndefined(mySettings?.[field])) {
                    cache[field] =  mySettings[field];
                    mySettings[field] = emptyValue;

                } else if (!_.isUndefined(mySettings?.index?.[field])) {
                    cache[field] = mySettings.index[field];
                    mySettings.index[field] = emptyValue;

                } else {
                    //Use original
                    cache[field] = optimizations.getRestrictionsIndexValue(this.alias, field);

                    if (_.isNil(mySettings)) {
                        mySettings = {
                            index: {
                                [field]: emptyValue
                            }
                        };
                    } else if (_.isNil(mySettings?.index)) {
                        mySettings.index = {
                            [field]: emptyValue
                        };
                    } else {
                        mySettings.index[field] = emptyValue;
                    }
                }
            }

            const newIndex = await super.cloneIndex(mySettings, ...args);
            optimizations.setRestrictionsIndex(newIndex, cache);
            return newIndex;
        }

        /**
         * Aliases the index and points the alias to its cached restrictions
         * @param index {string} Index to be aliased
         * @param args {...*} Other es-odm arguments
         * @returns {Promise<void>}
         */
        static async aliasIndex(index, ...args) {
            if (!optimizations.isRestrictionsEnabled()) {
                return super.aliasIndex(...arguments);
            }

            //===== Always create alias only =====

            const aliasResult = await super.aliasIndex(index, ...args);
            optimizations.setRestrictionsIndex(this.alias, void 0, index);

            if (!optimizations.isKnownRestrictionIndex(index)) {
                //Edge case - we don't know the index
                const settings = await super.getSettings();
                const allValues = Object.values(settings)[0];

                const cache = {};
                const fields = optimizations.getRestrictionsFields();
                for (const field of fields) {
                    cache[field] = allValues.settings.index[field] ?? null;
                }
                optimizations.setRestrictionsIndex(index, cache);
            }

            return aliasResult;
        }

        /**
         * Atomically moves the alias to the index and updates the cached restrictions
         * @param index {string} Index to be newly aliased
         * @param removeOriginalIndex {boolean=} True to delete the originally aliased index as well
         * @param args {...*} Other es-odm arguments
         * @returns {Promise<string | void>} Originally aliased index, if there was any
         */
        static async swapAlias(index, removeOriginalIndex = false, ...args) {
            if (!optimizations.isRestrictionsEnabled()) {
                return super.swapAlias(...arguments);
            }

            //===== Move alias, possibly delete the original index =====

            const originalIndex = await super.swapAlias(index, removeOriginalIndex, ...args);
            if (removeOriginalIndex && !_.isNil(originalIndex) && (originalIndex !== index)) {
                optimizations.removeRestrictionsIndex(originalIndex);
            }
            optimizations.setRestrictionsIndex(this.alias, void 0, index);

            if (!optimizations.isKnownRestrictionIndex(index)) {
                //Edge case - we don't know the index
                const settings = await super.getSettings();
                const allValues = Object.values(settings)[0];

                const cache = {};
                const fields = optimizations.getRestrictionsFields();
                for (const field of fields) {
                    cache[field] = allValues.settings.index[field] ?? null;
                }
                optimizations.setRestrictionsIndex(index, cache);
            }

            return originalIndex;
        }

        //Delete records
        /**
         * Deletes the alias and its cached restrictions
         * @param args {...*} es-odm arguments
         * @returns {Promise<void>}
         */
        static async deleteAlias(...args) {
            if (!optimizations.isRestrictionsEnabled()) {
                return super.deleteAlias(...arguments);
            }

            //===== Always delete alias only =====

            const deleteResult = await super.deleteAlias(...args);
            optimizations.removeRestrictionsIndex(this.alias);
            return deleteResult;
        }

        /**
         * Deletes the index with its alias and their cached restrictions
         * @param args {...*} es-odm arguments
         * @returns {Promise<void>}
         */
        static async deleteIndex(...args) {
            if (!optimizations.isRestrictionsEnabled()) {
                return super.deleteIndex(...arguments);
            }

            //===== Always delete index and alias =====

            const realIndex = await super.getIndex();
            const deleteResult = await super.deleteIndex(...args);
            optimizations.removeRestrictionsIndex(realIndex);
            optimizations.removeRestrictionsIndex(this.alias);
            return deleteResult;
        }

        //Mock data
        /**
         * Returns the settings with the restricted fields replaced by the cached original values
         * @param args {...*} es-odm arguments
         * @returns {Promise<import('@elastic/elasticsearch').estypes.IndicesGetSettingsResponse>} ES response
         */
        static async getSettings(...args) {
            if (!optimizations.isRestrictionsEnabled()) {
                return super.getSettings(...arguments);
            }

            //===== Mock ES output data =====

            const settings = await super.getSettings(...args);

            const fields = optimizations.getRestrictionsFields();
            for (const index of Object.keys(settings)) {
                for (const field of fields) {
                    let originalValue = optimizations.getRestrictionsIndexValue(index, field);
                    if (_.isNull(originalValue)) {
                        originalValue = optimizations.getRestrictionsDefaultValue(field);
                    }

                    if (!_.isNull(originalValue)) {
                        settings[index].settings.index[field] = originalValue;
                    } else {
                        delete settings[index].settings.index[field];
                    }
                }
            }

            return settings;
        }

        /**
         * Puts the settings with the restricted fields kept restricted, caches their requested values
         * @param settings {Record<string, *>} ES settings
         * @param args {...*} Other es-odm arguments
         * @returns {Promise<import('@elastic/elasticsearch').estypes.IndicesPutSettingsResponse>} ES response
         */
        static async putSettings(settings, ...args) {
            if (!optimizations.isRestrictionsEnabled()) {
                return super.putSettings(...arguments);
            }

            //===== Mock ES input data =====

            const mySettings = _.cloneDeep(settings);
            const fields = optimizations.getRestrictionsFields();
            for (const field of fields) {
                if (!_.isUndefined(mySettings?.[field]) && !_.isUndefined(mySettings?.index?.[field])) {
                    throw Error(`Error when putting settings into an index - "${field}" specified both inside and outside "index" object!`);
                }
            }

            const cache = {};
            for (const field of fields) {
                //Null resets the field to its default, it is cached and released like any other value
                const emptyValue = optimizations.getRestrictionsEmptyValue(field);
                if (!_.isUndefined(mySettings?.[field])) {
                    cache[field] = mySettings[field];
                    mySettings[field] = emptyValue;

                } else if (!_.isUndefined(mySettings?.index?.[field])) {
                    cache[field] = mySettings.index[field];
                    mySettings.index[field] = emptyValue;

                } else {
                    //Use original
                    cache[field] = optimizations.getRestrictionsIndexValue(this.alias, field);

                    //Do not touch the body
                }
            }
            optimizations.setRestrictionsIndex(this.alias, cache, void 0, true);

            return super.putSettings(mySettings, ...args);
        }

        //Optimizations
        /**
         * Returns optimal bulk size of this index
         * @returns {Promise<number>}
         */
        static async _getBulkSize() {
            return optimizations.getBulkSize(this);
        }
    };
}

/**
 * Checks main indices validity
 * @param mainIndices {Record<string, IndexInfo>}
 * @returns {Record<string, string>}
 */
function _checkMainIndices(mainIndices) {
    const map = {};
    const knownNames = [META_INDEX];     //Version index is reserved
    for (const [key, indexConfig] of Object.entries(mainIndices)) {
        if (_.isEmpty(indexConfig.name) || !_.isString(indexConfig.name)) {
            throw Error(`INDICES: In index '${key}' you must specify correct index name.`);
        }
        knownNames.forEach((knownName) => {
            if (knownName === indexConfig.name) {
                throw Error(`INDICES: In index '${key}' the name '${indexConfig.name}' has been already used.`);
            }
        });

        map[key] = key;
        knownNames.push(indexConfig.name);
    }
    return map;
}

/**
 * Creates internal array with information in which versions the index is allowed
 * @param indexInfo {IndexInfo}
 * @returns {Array<{major: number, minor: number, patch: number, allowed: boolean}>}
 */
function _generateAllowedObjects(indexInfo) {
    const indexAllowedInfo = indexInfo.allowed;
    if (!indexAllowedInfo) {
        return [{
            major: 0,
            minor: 0,
            patch: 0,
            allowed: true
        }];

    } else {
        if (!_.isBoolean(indexAllowedInfo.initial)) {
            throw Error(`Initial 'allowed' value is not specified in index '${indexInfo.name.toUpperCase()}'.`);
        }

        const values = [];
        //Initial value
        values.push({
            major: 0,
            minor: 0,
            patch: 0,
            allowed: (indexAllowedInfo.initial === true)
        });
        //Version changes
        indexAllowedInfo.versions?.map((item) => {
            const versionParts = item.from.split(`.`);
            const version = {
                major: parseInt(versionParts[0], 10),
                minor: parseInt(versionParts[1], 10),
                patch: parseInt(versionParts[2], 10),
                allowed: (item.allowed === true)
            };
            //Ensure there are no duplicities
            if (values.some((oldItem) => (oldItem.major === version.major) && (oldItem.minor === version.minor) && (oldItem.patch === version.patch))) {
                throw Error(`Found multiple 'allowed' specifications for version '${item.from}' in index '${indexInfo.name.toUpperCase()}'.`);
            }
            values.push(version);
        });

        //Sort
        values.sort((a, b) => {
            if (a.major !== b.major) {
                return a.major - b.major;
            } else if (a.minor !== b.minor) {
                return a.minor - b.minor;
            } else {
                return a.patch - b.patch;
            }
        });

        return values;
    }
}

/**
 * Checks if given indices are allowed for given version and returns the correct subset. Optionally throws when not allowed index is specified.
 * @param version {string} Version of the migration (may contain :position)
 * @param indices {string | Array<string>} Single or list of indices to be checked
 * @param throwable {boolean} Throw when not allowed index has been specified?
 * @returns {string | Array<string>} Resulting index/indices
 */
function getAllowedIndices(version, indices, throwable) {
    const isSingle = !_.isArray(indices);
    indices = _.castArray(indices);

    const maxVersionObject = {
        major: Number.MAX_SAFE_INTEGER,
        minor: Number.MAX_SAFE_INTEGER,
        patch: Number.MAX_SAFE_INTEGER
    };

    const internalVersion = version.split(`:`)[0];
    const internalVersionParts = internalVersion.split(`.`);
    const versionObject = {
        major: parseInt(internalVersionParts[0], 10),
        minor: parseInt(internalVersionParts[1], 10),
        patch: parseInt(internalVersionParts[2], 10)
    };

    const results = [];
    for (const index of indices) {
        const versionsInfo = allowedIndices[index];
        let correctVersionInfo;

        if (_.isArray(versionsInfo)) {
            for (let i = 0; i < versionsInfo.length; i++) {
                const from = versionsInfo[i];
                const to = ((i + 1) < versionsInfo.length) ? versionsInfo[i + 1] : maxVersionObject;

                if (_isInside(from, to, versionObject)) {
                    correctVersionInfo = versionsInfo[i];
                    break;
                }
            }
        }

        if (correctVersionInfo?.allowed === true) {
            results.push(index);
        } else if (throwable) {
            throw Error(`Usage of index '${index}' in version '${version}' is not allowed.`);
        }
    }

    return isSingle ? results[0] : results;
}

/**
 * Checks if given version is inside of given boundary
 * @param from {{major: number, minor: number, patch: number}} Inclusive
 * @param to {{major: number, minor: number, patch: number}} Exclusive
 * @param check {{major: number, minor: number, patch: number}}
 * @returns {boolean}
 */
function _isInside(from, to, check) {
    if (from.major > check.major || (from.major === check.major && from.minor > check.minor) || (from.major === check.major && from.minor === check.minor && from.patch > check.patch)) {
        return false;

    } else if (to.major < check.major || (to.major === check.major && to.minor < check.minor) || (to.major === check.major && to.minor === check.minor && to.patch <= check.patch)) {
        return false;

    } else {
        return true;
    }
}

/**
 * Calls an arbitrary ES API through the ODM library (which retries ES 429 responses) and returns the response body
 * @param path {string} Dot-separated path of the ES client API, e.g. "indices.stats" or "snapshot.create"
 * @param params {Record<string, *>=} API parameters
 * @param additional {{asStream?: boolean}=} "asStream" streams the response and parses it, bypassing the maximum string length
 * @returns {Promise<*>} Response body
 */
async function callEs(path, params = void 0, additional = void 0) {
    const response = await esOdm.callEs(path, params, additional);
    return response.body;
}

/**
 * Lock given tenant, updates script compilations rate
 * @param tenant {string}
 * @returns {Promise<void>}
 */
async function lockTenant(tenant) {
    await callEs(`cluster.putSettings`, {
        persistent : {
            'script.max_compilations_rate': `use-context`,
            'script.context.update.max_compilations_rate': `1000/1m`
        }
    });
    logger.debug(`Script rates updated.`);

    if (BLOCK_INDICES.read || BLOCK_INDICES.write) {
        logger.debug(`Locking tenant '${tenant}'...`);
        await callEs(`indices.putSettings`, {
            index: `${tenant}_*`,
            settings: {
                index: {
                    blocks: {
                        read: (BLOCK_INDICES.read) ? true : null,
                        write: (BLOCK_INDICES.write) ? true : null
                    }
                }
            }
        });
        logger.info(`Tenant '${tenant}' has been locked.`);
    }
}

/**
 * Refreshes and unlocks given tenant
 * @param tenant {string}
 * @returns {Promise<void>}
 */
async function unlockTenant(tenant) {
    logger.debug(`Refreshing tenant '${tenant}'...`);
    await callEs(`indices.refresh`, {
        index: `${tenant}_*`
    });
    logger.debug(`Tenant '${tenant}' has been refreshed.`);

    if (BLOCK_INDICES.read || BLOCK_INDICES.write) {
        logger.debug(`Unlocking tenant '${tenant}'...`);
        await callEs(`indices.putSettings`, {
            index: `${tenant}_*`,
            settings: {
                index: {
                    blocks: {
                        read: null,
                        write: null
                    }
                }
            }
        });
        logger.info(`Tenant '${tenant}' has been unlocked.`);
    }
}

/**
 * Opens indices to be used by given node, check main index existence
 * @param migrationProcess {NodeIndices}
 * @returns {Promise<void>}
 */
async function openIndices(migrationProcess) {
    const mainIndex = migrationProcess._index;
    if (!_.isEmpty(mainIndex)) {
        //Check if main index exist
        //Other indices are not checked, as we don't know what's going to happen there
        const inputOdmExistence = await odms[mainIndex].indexExists();
        if (!inputOdmExistence) {
            throw Error(`'${migrationProcess._migrations[0].version}': Requested INDEX: '${mainIndex}' doesn't exist.`);
        }
    }

    //=== Input indices, main index included
    const inputIndices = migrationProcess._inputIndices;
    const inputOdms = inputIndices.map((index) => odms[index]);

    //Refresh
    for (const Odm of inputOdms) {
        try {
            await Odm.refresh();
        } catch (e) {
            //Doesn't exist, probably OK
        }
    }

    if (BLOCK_INDICES.read || BLOCK_INDICES.write) {
        if (BLOCK_INDICES.read) {
            for (const Odm of inputOdms) {
                try {
                    //Unlock read
                    await Odm.putSettings({
                        blocks: {
                            read: null
                        }
                    });
                } catch (e) {
                    //Doesn't exist, probably OK
                }
            }
        }

        //== Output indices, main index included
        const outputIndices = migrationProcess._outputIndices;
        let outputOdms = outputIndices.map((index) => odms[index]);
        //Filter only existing ones
        outputOdms = await getExistingModels(outputOdms);
        for (const Odm of outputOdms) {
            //Unlock both read and write
            await Odm.putSettings({
                blocks: {
                    read: null,
                    write: null
                }
            });
        }
    }
}

/**
 * Closes indices after the node has been finished
 * @param migrationProcess {NodeIndices}
 * @returns {Promise<void>}
 */
async function closeIndices(migrationProcess) {
    if (BLOCK_INDICES.read || BLOCK_INDICES.write) {
        //== Output indices only, main index included
        const outputIndices = migrationProcess._outputIndices;
        let outputOdms = outputIndices.map((index) => odms[index]);

        //Filter only existing ones
        outputOdms = await getExistingModels(outputOdms);
        for (const Odm of outputOdms) {
            //And lock both read and write
            await Odm.putSettings({
                blocks: {
                    read: (BLOCK_INDICES.read) ? true : null,
                    write: (BLOCK_INDICES.write) ? true : null
                }
            });
        }
    }
}

/**
 * Migrates ES indices to use aliases
 * @returns {Promise<void>}
 */
async function migrateToAliases() {
    logger.debug(`Checking if existing indices use aliases...`);

    let counter = 0;
    const allOdms = Object.keys(_indicesMap).map((index) => odms[index]);
    const existingModels = await getExistingModels(allOdms);
    for (const Odm of existingModels) {
        logger.trace(`Checking alias '${Odm.alias}'...`);

        const realIndex = await Odm.getIndex();
        if (realIndex === Odm.alias) {
            logger.debug(`Index '${Odm.alias}' isn't aliased -> aliasing now...`);

            let newSettings;
            const originalSettings = await Odm.getSettings();
            if (Object.values(originalSettings)?.[0]?.settings?.index?.soft_deletes?.enabled === `false`) {
                //Ensure soft_deletes will be enabled on newly created indices
                newSettings = {
                    index: {
                        soft_deletes: {
                            enabled: true
                        }
                    }
                };
            }

            await Odm.putSettings({
                blocks: {
                    write: true
                }
            });

            //Named in advance - the clone may exist even when the clone request fails
            const newIndex = Odm._generateIndex();
            try {
                await Odm.cloneIndex(newSettings, newIndex);
                await Odm.swapAlias(newIndex, true);
            } catch (e) {
                //The alias swap is atomic - unless it has happened, the original index still holds the data, so release it and drop the clone
                try {
                    if (await Odm.getIndex() === realIndex) {
                        const cloneExists = await callEs(`indices.exists`, {
                            index: newIndex
                        });
                        if (cloneExists) {
                            await callEs(`indices.delete`, {
                                index: newIndex
                            });
                        }
                        await Odm.putSettings({
                            blocks: {
                                write: null
                            }
                        });
                    }
                } catch (cleanUpError) {
                    logger.error(`Unable to release index '${realIndex}' after its failed aliasing - ${cleanUpError}!`);
                }
                throw e;
            }
            counter++;

            await Odm.putSettings({
                blocks: {
                    write: null
                }
            });

            logger.info(`Index '${Odm.alias}' has been aliased, new index is '${newIndex}'.`);
        }
    }

    if (counter > 0) {
        logger.debug(`${counter} indices have been aliased.`);
    } else {
        logger.debug(`No index has been aliased.`);
    }
}

/**
 * Checks if the index has been created by an older index version than the cluster has, even within the same ES major version - a BULK node
 * rewriting the whole index then saves it into a new index right away
 * @param Odm {OdmClass}
 * @returns {Promise<boolean>} False also when the versions are not known
 */
async function isIndexOutdated(Odm) {
    //Index version of the nodes, a newly created index gets the version of the cluster
    const nodesInfo = await callEs(`nodes.info`, {
        filter_path: `nodes.*.index_version`
    });
    const nodeVersions = Object.values(nodesInfo?.nodes ?? {}).map((node) => Number(node?.index_version)).filter((version) => (_.isFinite(version) && (version > 0)));
    if (_.isEmpty(nodeVersions)) {
        return false;
    }

    const settings = await Odm.getSettings();
    const indexVersion = Number(Object.values(settings)[0]?.settings?.index?.version?.created);
    return (_.isFinite(indexVersion) && (indexVersion < Math.min(...nodeVersions)));
}

/**
 * Always reindexes the meta index, then every existing index of the indices info created by another ES major version than the new meta index
 * ES reads indices created by any version of the current and the previous major, only a major upgrade requires them to be rewritten.
 * When the major cannot be derived reliably from "index.version.created", the whole version is compared instead.
 * @returns {Promise<void>}
 */
async function updateIndices() {
    logger.info(`Checking for outdated indices...`);

    //Always update the meta index
    await _updateIndex(_metaOdm);

    const masterSettings = await _metaOdm.getSettings();
    const masterIndexBuild = Object.values(masterSettings)[0].settings.index.version?.created;
    const masterMajor = _getIndexVersionMajor(masterIndexBuild);
    const compareMajors = (!_.isNil(masterMajor) && await _isClusterMajor(masterMajor));
    if (!compareMajors) {
        logger.debug(`The ES major version of the index version '${masterIndexBuild}' cannot be confirmed by the ES versions of the nodes, comparing whole index versions.`);
    }

    let counter = 0;
    const allOdms = Object.values(odms);
    const existingModels = await getExistingModels(allOdms);
    for (const Odm of existingModels) {
        logger.debug(`Checking index '${Odm.alias}'...`);

        const settings = await Odm.getSettings();
        const indexBuild = Object.values(settings)[0].settings.index.version?.created;

        const isOutdated = (compareMajors) ?
            (_getIndexVersionMajor(indexBuild) !== masterMajor) :
            (indexBuild !== masterIndexBuild);
        if (!indexBuild || isOutdated) {
            logger.info(`Index '${Odm.alias}' is outdated, updating now...`);
            await _updateIndex(Odm);
            logger.info(`Index '${Odm.alias}' has been updated.`);
            counter++;
        }
    }

    if (counter > 0) {
        logger.info(`${counter} indices have been updated.`);
    } else {
        logger.info(`No index needs to be updated.`);
    }
}

/**
 * Returns the ES major version encoded in an index version ID ("index.version.created", "index_version" of the nodes)
 * Both the release based IDs (7171099 is 7.17.10) and the index version IDs since ES 8.11 (8500003, 9111000) carry the major in millions
 * @param indexVersion {string | number | undefined} Index version ID
 * @returns {number | undefined} Major version, undefined when the ID is not a positive number
 */
function _getIndexVersionMajor(indexVersion) {
    const version = Number(indexVersion);
    return (_.isFinite(version) && (version > 0)) ? Math.floor(version / 1000000) : void 0;
}

/**
 * Checks that every node of the cluster runs an ES release of given major version
 * Guards "_getIndexVersionMajor" - the major derived from an index version ID must match the major of the release which created it
 * @param major {number} Expected major version
 * @returns {Promise<boolean>} False also when the versions of the nodes are not known
 */
async function _isClusterMajor(major) {
    const nodesInfo = await callEs(`nodes.info`, {
        filter_path: `nodes.*.version`
    });
    const nodeMajors = Object.values(nodesInfo?.nodes ?? {}).map((node) => parseInt(node?.version, 10));
    return (!_.isEmpty(nodeMajors) && nodeMajors.every((nodeMajor) => (nodeMajor === major)));
}

/**
 * Updates a single index by reindexing it
 * @param Odm {OdmClass}
 * @returns {Promise<void>}
 */
async function _updateIndex(Odm) {
    //Refresh and unlock
    await Odm.refresh();
    await Odm.putSettings({
        blocks: {
            read: null,
            write: null
        }
    });

    //Fetch mapping and settings
    const mapping = await Odm.getMapping();
    const myMapping = Object.values(mapping)[0].mappings;

    const settings = await Odm.getSettings();
    const mySettings = Object.values(settings)[0].settings;

    //Create a new index, restricted when the restrictions are enabled
    const newIndex = await safeCreateIndex(Odm, mySettings, {}, myMapping);

    //Reindex as a task - a single request waiting for the whole reindex would time out on a large index
    let taskId = void 0;
    try {
        const bulkSize = await Odm._getBulkSize();
        const task = await Odm.reindex(newIndex, void 0, bulkSize, false);
        taskId = task.task;
        await _waitForReindex(Odm, taskId);
    } catch (e) {
        if (taskId) {
            //A failed wait does not stop the task - it would keep writing and re-create the deleted index
            try {
                await callEs(`tasks.cancel`, {
                    task_id: taskId,
                    wait_for_completion: true
                });
            } catch (cancelError) {
                //The task has already finished
            }
        }

        //The original index still holds the alias - do not leave the new one behind
        try {
            await callEs(`indices.delete`, {
                index: newIndex
            });
        } catch (deleteError) {
            logger.error(`Unable to delete index '${newIndex}' after its failed update - ${deleteError}`);
        }
        throw e;
    }

    //Atomically switch alias and delete the old index
    await Odm.swapAlias(newIndex, true);

    //Restore replicas and refreshes right away - the index may not be part of the backup, so a later failure would leave it restricted
    if (optimizations.isKnownRestrictionIndex(newIndex)) {
        const originalSettings = {};
        for (const field of optimizations.getRestrictionsFields()) {
            originalSettings[field] = optimizations.getRestrictionsIndexValue(newIndex, field);
        }

        await callEs(`indices.putSettings`, {
            index: newIndex,
            settings: {
                index: originalSettings
            }
        });
    }
}

/**
 * Waits for the reindex task of an index update, throws when the task fails or does not write every document
 * @param Odm {OdmClass}
 * @param taskId {string}
 * @returns {Promise<void>}
 */
async function _waitForReindex(Odm, taskId) {
    //Small indices finish within a moment, large ones are checked at the regular interval
    let checkInterval = 100;
    let failedChecks = 0;
    let nextReport = Date.now() + (REPORT_SECONDS * 1000);
    let taskInfo;
    do {
        try {
            taskInfo = await callEs(`tasks.get`, { task_id: taskId });
            failedChecks = 0;
        } catch (e) {
            //The wait may take hours - do not give up on a single failed check
            if (++failedChecks > RETRIES.maxRetries) {
                throw e;
            }
            taskInfo = void 0;
        }

        if (taskInfo?.completed === true) {
            break;
        }

        if (nextReport < Date.now()) {
            nextReport = Date.now() + (REPORT_SECONDS * 1000);
            const status = taskInfo?.task?.status;
            const progress = (status?.total > 0) ? ` (${status.created + status.updated} of ${status.total} documents)` : ``;
            logger.info(`Waiting for index '${Odm.alias}' to be updated${progress}...`);
        }

        await new Promise((resolve) => {
            setTimeout(resolve, checkInterval);
        });
        checkInterval = Math.min(checkInterval * 2, CHECK_INTERVALS.task);

        // eslint-disable-next-line no-constant-condition
    } while (true);

    if (!_.isNil(taskInfo.error)) {
        throw Error(`Update of index '${Odm.alias}' failed: ${JSON.stringify(taskInfo.error)}`);
    }

    //Rejected documents do not fail the task, they are listed among its failures
    const response = taskInfo.response;
    if (!_.isEmpty(response?.failures)) {
        throw Error(`Update of index '${Odm.alias}' failed: ${JSON.stringify(response.failures.slice(0, 5))}`);
    } else if (!_.isNil(response?.canceled)) {
        throw Error(`Update of index '${Odm.alias}' has been canceled: ${response.canceled}`);
    } else if ((response?.created ?? 0) + (response?.updated ?? 0) !== response?.total) {
        throw Error(`Update of index '${Odm.alias}' wrote only ${(response?.created ?? 0) + (response?.updated ?? 0)} of ${response?.total} documents.`);
    }
}

/**
 * Returns existing ODMs of given ODMs
 * @param allOdms {Array<OdmClass>}
 * @returns {Promise<Array<OdmClass>>}
 */
async function getExistingModels(allOdms) {
    const existingOdms = [];
    for (const Odm of allOdms) {
        const indexExists = await Odm.indexExists();
        if (indexExists) {
            existingOdms.push(Odm);
        }
    }

    return existingOdms;
}

/**
 * Sends ES bulk request through the ODM library, which splits the payload above its maximum request size and on "Request Entity Too Large" and "Invalid string length"
 * It is necessary for the bulk elements to be of the same type, eg. you cannot mix save and delete requests
 * @param bulkSave {Array<Record<string, *>>}
 * @param errorMessage {string=} Message of the error thrown when any of the bulk items fails
 * @param MyOdm {OdmClass=} When specified, the average document size of this ODM is updated from the sent documents
 * @returns {Promise<BulkResponse>} ES bulk response
 */
async function sendBulk(bulkSave, errorMessage = `Failed when performing bulk operation`, MyOdm = void 0) {
    const esResult = await esOdm.sendBulk(bulkSave, false);

    if (esResult.errors) {
        await _retryRejectedItems(bulkSave, esResult);
    }

    if (esResult.errors) {
        const failedItems = esResult.items
            .map((item) => Object.values(item)[0])
            .filter((itemResult) => !_.isNil(itemResult?.error))
            .map((itemResult) => `${itemResult._index}:${itemResult._id} - ${itemResult.error.reason}`);
        throw Error(`${errorMessage} - ${failedItems.join(`,`)}`);
    }

    if (!_.isNil(MyOdm)) {
        const sourceFields = bulkSave.filter((singleData, index) => (index % 2 === 1));
        await optimizations.updateDocumentSize(MyOdm, sourceFields);
    }

    return esResult;
}

/**
 * Sends again the bulk items ES has rejected with status 429 (full write queue, indexing pressure) - a rejected item has not been executed
 * Retries only while every failed item has been rejected, any other failure fails the bulk anyway; updates the given response in place
 * @param bulkSave {Array<Record<string, *>>} The sent bulk
 * @param esResult {BulkResponse} ES bulk response of the sent bulk
 * @returns {Promise<void>}
 */
async function _retryRejectedItems(bulkSave, esResult) {
    //Split the bulk into its operations - a "delete" has no source line
    const operations = [];
    for (let i = 0; i < bulkSave.length; i++) {
        if (_.isNil(bulkSave[i].delete)) {
            operations.push([bulkSave[i], bulkSave[i + 1]]);
            i++;
        } else {
            operations.push([bulkSave[i]]);
        }
    }
    if (operations.length !== esResult.items.length) {
        //Unexpected response, do not risk sending wrong operations
        return;
    }

    const maxRetries = Number(RETRIES.maxRetries);
    let retryCounter = 0;
    while (esResult.errors && (retryCounter < maxRetries)) {
        const failedPositions = [];
        let isRejectedOnly = true;
        esResult.items.forEach((item, position) => {
            const itemResult = Object.values(item)[0];
            if (!_.isNil(itemResult?.error)) {
                failedPositions.push(position);
                isRejectedOnly = isRejectedOnly && (itemResult.status === 429);
            }
        });
        if (!isRejectedOnly) {
            return;
        }

        retryCounter++;
        logger.warn(`ES has rejected ${failedPositions.length} bulk item(s) with status 429, sending them again (try ${retryCounter} of ${maxRetries}).`);
        //The same policy as the ODM library uses for 429 responses, with a random drift so the rejected bulks of all workers are not sent again at once
        const sleepTime = 100 * (Number(RETRIES.base) ** retryCounter);
        await new Promise((resolve) => {
            setTimeout(resolve, sleepTime * (0.8 + (Math.random() * 0.4)));
        });

        const retryResult = await esOdm.sendBulk(failedPositions.flatMap((position) => operations[position]), false);
        failedPositions.forEach((position, index) => {
            esResult.items[position] = retryResult.items[index];
        });
        esResult.errors = esResult.items.some((item) => !_.isNil(Object.values(item)[0]?.error));
    }
}

/**
 * Tries to create a new ES index, automatically removes not allowed settings parameters
 * @param MyOdm {OdmClass}
 * @param mySettings {Record<string, *>} Original settings object
 * @param updatedSettings {Record<string, *>} User changes on settings
 * @param myMapping {Record<string, *>} Mapping object
 * @param iteration {number=} How many times we tried to strip the invalid parameters
 * @param indexRetry {number=} How many times we have to delete incorrect index (see note in code)
 * @returns {Promise<string>} Output index in case this was successful
 */
async function safeCreateIndex(MyOdm, mySettings, updatedSettings, myMapping, iteration = 0, indexRetry = 0) {
    const knownForbiddenItems = [`index.creation_date`, `index.resize`, `index.provided_name`, `index.routing`, `index.uuid`, `index.version`, `index.routing_partition_size`, `index.soft_deletes`];
    for (const knownForbiddenItem of knownForbiddenItems) {
        _.set(mySettings, knownForbiddenItem, void 0);
    }

    try {
        //Prepare new index; do NOT set alias yet
        return await MyOdm.createIndex({
            settings: mySettings,
            mappings: myMapping
        }, false);

    } catch (esError) {
        logger.debug(`Error when trying to create new index, indexRetry: '${indexRetry}', iteration: '${iteration}', settings: '${JSON.stringify(mySettings)}', mapping: '${JSON.stringify(myMapping)}'.`);

        let rootCauses = esError.meta?.body?.error?.root_cause;
        if (_.isEmpty(rootCauses)) {
            throw Error(`Error when creating new index - ${esError.meta?.body?.error?.reason ?? esError.message}.`, { cause: esError });
        }
        if (!_.isArray(rootCauses)) {
            if (Object.keys(rootCauses).every((key) => _.isString(key) && !_.isEmpty(key) && Number.isInteger(+key) && parseInt(key, 10) >= 0)) {
                //Sometimes we receive array-like object with string keys -> make it an array
                rootCauses = Object.values(rootCauses);
            } else {
                rootCauses = _.castArray(rootCauses);
            }
        }
        rootCauses = (_.isArray(rootCauses)) ? rootCauses : _.castArray(rootCauses);
        const suppressed = esError.meta?.body?.error?.suppressed;

        if (rootCauses.length === 1 && rootCauses[0].type === `resource_already_exists_exception` && !suppressed) {
            //There is a bug in ES if we send way too much (failing) requests to create an index.
            //Once the request finally proceeds, it is stated that the index already exists.
            //But that's not possible, as we use random uuid-v4 which is re-generated for each request.
            //What seems to work is to delete this new index and start again.

            if (indexRetry < RETRIES.maxRetries) {
                await optimizations.sleep(indexRetry);
                indexRetry++;

                await callEs(`indices.delete`, {
                    index: rootCauses[0].index
                });
                return safeCreateIndex(MyOdm, mySettings, updatedSettings, myMapping, 0, indexRetry);
            } else {
                throw Error(`Error when creating new index, ES too many times responded with "resource_already_exists_exception".`, { cause: esError });
            }
        }

        if (iteration >= 10) {
            throw Error(`Error when creating new index, exceeded max number of retries - ${esError.meta?.body?.error?.reason ?? esError.message}.`, { cause: esError });
        }

        let errors = [...rootCauses];
        if (_.isArray(suppressed)) {
            errors.push(...suppressed);
        }

        errors = _.compact(errors);
        if (_.isEmpty(errors) || errors.some((error) => (_.isEmpty(error) || (_.isEmpty(error.type) || (_.isEmpty(error.reason)) || (error.type !== `illegal_argument_exception` && error.type !== `validation_exception`))))) {
            throw Error(`Error when creating new index - ${esError.meta?.body?.error?.reason ?? esError.message}.`, { cause: esError });
        }

        const illegalArgumentExceptions = errors.filter((error) => error.type === `illegal_argument_exception`);
        //Illegal argument exception + unknown settings
        const illegalUnknownSettings = illegalArgumentExceptions.map((error) => error.reason.match(/^unknown setting \[(.*?)]/));
        for (const illegalUnknownSetting of illegalUnknownSettings) {
            if (!_.isNil(illegalUnknownSetting) && !_.isNil(illegalUnknownSetting[1])) {
                _.set(mySettings, illegalUnknownSetting[1], void 0);
            }
        }
        //Illegal argument exception + private index settings
        const illegalPrivateSettings = illegalArgumentExceptions.map((error) => error.reason.match(/.*?private index setting \[(.*?)] can not be set explicitly/));
        for (const illegalPrivateSetting of illegalPrivateSettings) {
            if (!_.isNil(illegalPrivateSetting) && !_.isNil(illegalPrivateSetting[1])) {
                _.set(mySettings, illegalPrivateSetting[1], void 0);
            }
        }

        const validationExceptions = errors.filter((error) => error.type === `validation_exception`);
        //Validation exception + unknown settings
        const validationUnknownSettings = validationExceptions.map((error) => error.reason.match(/^unknown setting \[(.*?)]/));
        for (const validationUnknownSetting of validationUnknownSettings) {
            if (!_.isNil(validationUnknownSetting) && !_.isNil(validationUnknownSetting[1])) {
                _.set(mySettings, validationUnknownSetting[1], void 0);
            }
        }
        //Validation exception + private index settings
        const validationPrivateSettings = validationExceptions.map((error) => error.reason.match(/.*?private index setting \[(.*?)] can not be set explicitly/));
        for (const validationPrivateSetting of validationPrivateSettings) {
            if (!_.isNil(validationPrivateSetting) && !_.isNil(validationPrivateSetting[1])) {
                _.set(mySettings, validationPrivateSetting[1], void 0);
            }
        }

        _.mergeWith(mySettings, updatedSettings, (a, b) => _.isArray(b) ? b : void 0);

        return safeCreateIndex(MyOdm, mySettings, updatedSettings, myMapping, iteration + 1, indexRetry);
    }
}

/**
 * Restricts tenant indices
 * Disables refreshes and removes replicas
 * @param tenant {string}
 * @param nodes {Array<import('./Node.js').default>}
 * @returns {Promise<void>}
 */
async function restrictIndices(tenant, nodes) {
    const fields = [`number_of_replicas`, `auto_expand_replicas`, `refresh_interval`];

    //Find all output ODMs
    const outputOdms = _.uniq(_.compact(nodes.reduce((sum, node) => {
        sum.push(...node._outputIndices.map((usedIndex) => odms[usedIndex]));
        return sum;
    }, [])));

    const myStats = {};

    //Download data of ALL existing ODMs
    const allOdms = Object.values(_indicesMap).map((index) => odms[index]);
    const existingOdms = await getExistingModels(allOdms);
    for (const SingleOdm of existingOdms) {
        const settings = await SingleOdm.getSettings();
        for (const index of Object.keys(settings)) {
            myStats[index] = {
                alias: SingleOdm._parseIndex(index).alias,
                isOutput: (outputOdms.includes(SingleOdm)),
                data: {}
            };
            for (const field of fields) {
                myStats[index].data[field] = settings[index].settings.index[field] ?? null;
            }
        }
    }

    //Enable restrictions
    for (const index of Object.keys(myStats)) {
        if (myStats[index].isOutput) {
            const body = {};
            for (const field of fields) {
                body[field] = optimizations.getRestrictionsEmptyValue(field);
            }

            await callEs(`indices.putSettings`, {
                index: index,
                settings: {
                    index: body
                }
            });
        }
    }

    //Save original counts
    optimizations.enableRestrictions(fields, myStats);
}

/**
 * Removes restrictions from tenant indices
 * Restores refreshes and replicas
 * @returns {Promise<void>}
 */
async function releaseIndices() {
    const restrictions = optimizations.disableRestrictions();

    //Restore correct data
    for (const index of Object.keys(restrictions)) {
        //The cache still holds indices replaced during the migrations - skip them, any other failure must not pass unnoticed
        const indexExists = await callEs(`indices.exists`, {
            index: index
        });
        if (!indexExists) {
            continue;
        }

        await callEs(`indices.putSettings`, {
            index: index,
            settings: {
                index: {
                    ...restrictions[index]
                }
            }
        });
    }
}

/**
 * Checks if indices noted in meta index matches the real tenant indices
 * @param tenant {string}
 * @param meta {Record<string, *>} Meta (the _meta of the meta index)
 * @returns {Promise<void>}
 */
async function checkExistingIndices(tenant, meta) {
    if (!_.isArray(meta.indices)) {
        logger.info(`Meta index doesn't contain any information about the indices, skipping the index presence check.`);
        return;
    }

    const indicesInfo = await callEs(`indices.stats`, {
        index: `${tenant}_*`
    });

    //Parse index main part
    let existingIndices = Object.keys(indicesInfo?.indices || {});
    existingIndices = _.uniq(existingIndices.map((myIndex) => myIndex.split(`-`)[0].substring(tenant.length + 1)));

    //Check differences
    const missingIndices = _.difference(meta.indices, existingIndices);
    const extraIndices = _.difference(existingIndices, meta.indices);

    let isOk = true;
    if (!_.isEmpty(missingIndices)) {
        logger.fatal(`Following indices are noted in meta index but missing in database: ${missingIndices.join(`, `)}.`);
        isOk = false;
    }
    if (!_.isEmpty(extraIndices)) {
        logger.fatal(`Following indices are NOT noted in meta index but exist in database: ${extraIndices.join(`, `)}.`);
        isOk = false;
    }

    if (!isOk) {
        throw Error(`Migrations cannot process because of mismatch in indices.`);
    }
}

/**
 * Saves all tenant indices into meta, only main part of the index is saved
 * Also removes not existing aliases from averageDocumentSizes optimization object
 * @param tenant {string}
 * @param meta {Record<string, *>} Meta (the _meta of the meta index)
 * @returns {Promise<void>}
 */
async function saveNewIndices(tenant, meta) {
    const indicesInfo = await callEs(`indices.stats`, {
        index: `${tenant}_*`
    });

    if (_.isEmpty(indicesInfo?.indices)) {
        //No indices... Strange but OK
        meta.indices = [];

        if (!_.isEmpty(meta?._optimizations?.averageDocumentSizes)) {
            meta._optimizations.averageDocumentSizes = {};
        }

    } else {
        const myIndices = Object.keys(indicesInfo.indices);

        //Get sorted indices (aliases actually)
        meta.indices = myIndices.map((myIndex) => myIndex.split(`-`)[0].substring(tenant.length + 1));
        meta.indices = _.uniq(meta.indices.sort((a, b) => a.localeCompare(b, `en`)));

        if (!_.isEmpty(meta?._optimizations?.averageDocumentSizes)) {
            //Remove not existing indices (aliases) from average document sizes

            //Get aliases from indices
            const myAliases = _.uniq(myIndices.map((myIndex) => myIndex.split(`-`)[0]));

            //Remove not existing
            Object.keys(meta._optimizations.averageDocumentSizes).forEach((key) => {
                if (!myAliases.includes(key)) {
                    delete meta._optimizations.averageDocumentSizes[key];
                }
            });
        }
    }
}

export default {
    /** @returns {typeof esOdm.esErrors} */
    get _esErrors() { return _esErrors; },
    /** @returns {Record<string, string>} Index key -> index key */
    get _indicesMap() { return _indicesMap; },
    /** @returns {Record<string, OdmClass>} Index key -> ODM class */
    get odms() { return odms; },
    /** @returns {Record<string, OdmClass>} Index key -> ODM class without immediate refreshes */
    get restrictedOdms() { return restrictedOdms; },
    /** @returns {Record<string, string>} Alias -> index key */
    get aliasToName() { return aliasToName; },
    /** @returns {Record<string, string>} Index name -> index key */
    get nameToKey() { return nameToKey; },
    /** @returns {OdmClass} ODM class of the meta index */
    get _metaOdm() { return _metaOdm; },

    /** @type {typeof esOdm.BulkArray} */
    BulkArray: esOdm.BulkArray,

    createElastic: createElastic,
    getAllowedIndices: getAllowedIndices,
    callEs: callEs,
    lockTenant: lockTenant,
    unlockTenant: unlockTenant,
    openIndices: openIndices,
    closeIndices: closeIndices,
    migrateToAliases: migrateToAliases,
    isIndexOutdated: isIndexOutdated,
    updateIndices: updateIndices,
    getExistingModels: getExistingModels,
    sendBulk: sendBulk,
    safeCreateIndex: safeCreateIndex,

    restrictIndices: restrictIndices,
    releaseIndices: releaseIndices,

    checkExistingIndices: checkExistingIndices,
    saveNewIndices: saveNewIndices,
};

