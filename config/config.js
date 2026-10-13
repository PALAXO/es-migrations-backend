import nconf from 'nconf';

//Own instance on purpose - the default nconf export is a process-wide singleton shared with the consumer and the es-odm library,
//whose stores would otherwise shadow ours, and ours would replace the consumer's store of the same name
const config = new nconf.Provider();

config.env();
config.argv();
config.file(`conf`, { file: `${import.meta.dirname}/config.json` });

export default config;
