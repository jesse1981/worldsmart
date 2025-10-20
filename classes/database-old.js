const mysql = require('mysql');

function timeout(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

class database {
    #config = {}
    constructor( config ) {
        this.#config = config;
        this.connection = mysql.createConnection( config );
    }
    query( sql, args, attempts ) {
        return new Promise( ( resolve, reject ) => {
            attempts = attempts || 0;

            if(this.connection.state === 'disconnected'){
                //console.log("Connection is disconnected - reconnecting...");
                this.connection = mysql.createConnection( this.#config );
            }
            this.connection.query( sql, args, ( err, rows ) => {
                if ( err ) {
                    if (attempts < 3) {
                        console.log("Error in query - retrying...",err);
                        return timeout(10000).then(() => this.query(sql, args, (attempts + 1)));
                    }
                    else return reject( err );
                }
                resolve( rows );
            } );
        } );
    }
    close() {
        return new Promise( ( resolve, reject ) => {
            this.connection.end( err => {
                if ( err )
                    return reject( err );
                resolve();
            } );
        } );
    }
}

module.exports = database;