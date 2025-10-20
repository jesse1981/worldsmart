const mysql = require('mysql');
//const TunnelSSH = require('tunnel-ssh');
//const findFreePort = require('find-free-port');

var queryAsync = null;

function timeout(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

class database {
    constructor(config) {
        this.originalConfig = config;
        this.tunnel = null;
        this.pool = null;
    }

    async connect() {
        if (this.originalConfig.ssh) await this.connectWithTunnel();
        else {
            this.pool = mysql.createPool(this.originalConfig);
        }
    }

    async connectWithTunnel() {
        if (!this.originalConfig.ssh) throw new Error('SSH configuration is required for tunneled connections!');

        if (!this.tunnel) {
            const { ssh, ...dbConfig } = this.originalConfig;
            const port = await findFreePort(2000, 3000);

            this.tunnel = new TunnelSSH({
                ...ssh,
                dstPort: dbConfig.port,
                localPort: port,
            });

            await this.tunnel.connect();

            this.pool = mysql.createPool({
                ...dbConfig,
                port,
                host: '0.0.0.0', //'localhost',
            });
        }
    }

    async query(sql, params, attempts) {
        return new Promise(async (resolve, reject) => {
            if (!this.pool) await this.connect();

            try {
                this.pool.query(sql, params, (error, results, fields) => {
                    if (error) reject(error);
                    else resolve(results);
                });
            }
            catch (err) {
                if (attempts < 3) {
                    let DONT_RETRY_TYPES = [
                            "ER_BAD_FIELD_ERROR",
                            "ER_WARN_DATA_OUT_OF_RANGE",
                            "ER_TRUNCATED_WRONG_VALUE_FOR_FIELD",
                            "ER_BAD_NULL_ERROR",
                            "ER_PARSE_ERROR",
                            "ER_NON_UNIQ_ERROR",
                            "ER_EMPTY_QUERY",
                            "ER_DUP_ENTRY",
                            "Packets out of order",
                            "Cannot enqueue Query after fatal error"
                        ],
                        RETRY = true;
                    for (var qe in DONT_RETRY_TYPES) if (error.errorMessage.indexOf(DONT_RETRY_TYPES[qe])>-1) RETRY = false;
                    console.log("Error in query:",error);
                    if (RETRY) {
                        console.log("Retrying...")
                        return timeout(10000).then(async () => await this.query(sql, args, (attempts + 1)));
                    }
                    else reject( error );
                }
            }
        });
    }

    async close() {
        if (this.pool) {
            this.pool.end();
        }

        if (this.tunnel) await this.tunnel.close();
    }
}

module.exports = database;