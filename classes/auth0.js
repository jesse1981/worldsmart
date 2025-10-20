const fetch = require('node-fetch');
const fs    = require('fs');
const zlib  = require('zlib');
require('dotenv').config({ path: './.env' });

var exportParams = {
    "connection_id": process.env.AUTH0_conn_id,
    "format": "json",
    "fields": [
        {"name" : "user_id"},
        {"name" : "app_metadata.gigyaUID"},
        {"name" : "app_metadata.secondary"},
        {"name" : "given_name"},
        {"name" : "family_name"},
        {"name" : "created_at"},
        {"name" : "updated_at"},
        {"name" : "email"},
        {"name" : "email_verified"},
        {"name" : "user_metadata.given_name"},
        {"name" : "user_metadata.family_name"},
        {"name" : "user_metadata.store_id"},
        {"name" : "user_metadata.store_name"},
        {"name" : "user_metadata.card_number"},
        {"name" : "user_metadata.newsletter"},
        {"name" : "user_metadata.created_at"},
        {"name" : "user_metadata.mobile"},
        {"name" : "user_metadata.d365_tp"},
        {"name" : "user_metadata.card_pin"},
        {"name" : "user_metadata.age"},
        {"name" : "user_metadata.gender"},
        {"name" : "user_metadata.card_url"},
        {"name" : "user_metadata.is_lite"}
    ]
}

class auth0 {
	constructor(env) {
        console.log("Auth0 Environment:",env);
		this.client_id = process.env[`AUTH0_${env}_client_id`];
		this.client_secret = process.env[`AUTH0_${env}_client_secret`];
		this.client_domain = process.env[`AUTH0_${env}_client_domain`];
		this.version = process.env[`AUTH0_version`];
		this.token = "";
	}
	_getToken() {
		return new Promise((resolve,reject)=>{
			console.log("Getting Auth0 Token");
			var data = {
				"grant_type"    : "client_credentials",
				"client_id"     : this.client_id,
				"client_secret" : this.client_secret,
				"audience"      : `https://${this.client_domain}/api/${this.version}/`
			}
            fetch(`https://${this.client_domain}/oauth/token`,{ method: "POST", body: JSON.stringify(data), headers: { 'Content-type': 'application/json' }
            })
			.then(res => res.json())
			.then(jsn=>{
				if (jsn.access_token!=undefined) {
					this.token = jsn.access_token;
					resolve(true);
				}
				else reject(res);
			})
			.catch(err => {
				console.log(`_getToken ERROR: ${err}`);
				reject(err);
			})
		})
	}
	_call(endpoint,data,verb,attempts) {
		return new Promise((resolve,reject) => {
			data			= data || {};
			verb			= verb || "GET";
			attempts		= attempts || 0;
			var max_attempts = 3;

			var url = `https://${this.client_domain}/api/${this.version}/${endpoint}`;
			var options = { method: verb, headers: { 'Authorization': `Bearer ${this.token}`, 'Content-Type': 'application/json' }};
			
            if (verb!=="GET" && Object.keys(data).length !== 0) options.body = JSON.stringify(data);

            fetch(url,options)
			.then(res => res.json())
			.then(jsn=>{
				// Exceeding Rate Limit?
				/*
				if (jsn.statusCode != undefined && parseInt(jsn.statusCode)==429) {
					if (attempts < max_attempts) {
						attempts++;
						setTimeout(this._call,10000,endpoint,data,verb,attempts);
					}
					else reject(`Exceeded API Rate Limit`);
				}
				else if (jsn.statusCode != undefined && parseInt(jsn.statusCode) != 200) reject(res);
				else resolve(jsn);
				*/
                if (jsn.statusCode != undefined && parseInt(jsn.statusCode) && parseInt(jsn.statusCode) != 200) console.log("Fault Occured?",jsn.statusCode,url,jsn)
				resolve(jsn);
			})
			.catch(err => {
				reject(`_call ERROR: ${err}`);
			})
		});
    }
    _checkJob(job_id) {
        return new Promise((resolve,reject) => {
            let endpoint = `jobs/${job_id}`;
            this._call(endpoint)
            .then(res=>{
                if (res.status && res.status == "completed") resolve(res);
                else if (res.status) resolve(-1);
                else resolve(false);
            })
            .catch(err=>{
                reject(`auth0->_checkJob: ${err}`);
            })
        })
    }
    _usersFetch(search_term,page,per_page,results,resolve,reject,q_ext) {
        search_term = (search_term) ? escape(search_term):"";

        var endpoint = `users?`,
            query = `sort=created_at:1`,
            q_ext = (q_ext) ? q_ext:"";
        if (results.length && !(results.length % 1000)) { q_ext = `created_at:{${results[(results.length-1)].created_at} TO *]`; page = 0; }
        query += `&page=${page}`
        if (per_page) query += `&per_page=${per_page}`;
        if (search_term) query += `&q=${search_term}`;
        if (q_ext) query += escape(` AND ${q_ext}`)

        //console.log("auth0->users->endpoint",endpoint,query,q_ext);

        this._call(endpoint + query)
        .then(res=>{
            if (res.length) results = results.concat(res);
            //console.log("Result Count: ",res.length,results.length);

            if (per_page && res.length == per_page) this._usersFetch(unescape(search_term),(page+1),per_page,results,resolve,reject,q_ext);
            else resolve(results);
        })
    }
    users(search_term,page,per_page) {
        return new Promise((resolve,reject) => {
            page = parseInt(page) || 0;
			per_page = parseInt(per_page) || 100;

            new Promise((resolve,reject)=>{
                this._usersFetch(search_term,page,per_page,[],resolve,reject);
            })
            .then(results=>{
                resolve(results);
            })
			.catch(err=>{
				reject(err);
			})
        });
    }
	search(keys) {
		return new Promise((resolve,reject) => {
			var query = [];
			for (var i in keys) {
				query.push(escape(`${i}:"${keys[i]}"`));
			}
			var endpoint = `users?q=${query.join("&")}&search_engine=v3`;
			this._call(endpoint)
			.then(res=>{
				resolve(res);
			})
			.catch(err=>{
				reject(`search ERROR: ${err}`);
			})
		})
    }
    _exportPrepare(fields,job_id,resolve,reject) {
        job_id = job_id || 0;
        if (!job_id) {
            // Create Job
            let endpoint = "jobs/users-exports";
            if (fields) exportParams.fields = fields;
            this._call(endpoint,exportParams,"POST")
            .then(res=>{
                job_id = res.id;
                if (!job_id) reject(`Failed to get Job ID:`);
                else this._exportPrepare(fields,job_id,resolve,reject)
            })
            .catch(err=>{
                reject(`auth0->export: ${err}`)
            })
        }
        else {
            // Check Job
            this._checkJob(job_id)
            .then(res=>{
                console.log("Status:",res.status)
                if (res && res == -1) {
                    setTimeout(() => {
                        console.log("Retrying...");
                        this._exportPrepare(fields,job_id,resolve,reject);
                    },5000);
                }
                
                else if (res && res.status == "completed") {
                    console.log("exiting prepare...");
                    resolve(res);
                }
            })
        }
    }
    export(fields,job_id) {
        return new Promise((resolve,reject) => {
            new Promise((resolve,reject)=>{
                this._exportPrepare(fields,job_id,resolve,reject)
            })
            .then(res=>{
                // Download
                var url = res.location;

                fetch(url)
                .then(data=>{
                    if (data.ok) data.buffer().then(dat=>{
                        // Decompress
                        zlib.gunzip(dat, (err, buffer) => { 
                            if (!err) {
                                let res = buffer.toString();
                                let re  = /}[\s]?{/;
                                res = res.split(re);
                                res = `[${res.join("},{")}]`;
                                
                                var json = JSON.parse(res);
                                console.log("Retrieved ",json.length,"items");
                                resolve(json);
                            }
                            else {
                                console.log("Gunzip error:",err);
                            }
                        }); 
                    })
                })
                .catch(err=>{
                    reject(`Failed to download export: ${err}`);
                })
            })
        });
    }
	update(user_id,data) {
		return new Promise((resolve,reject) => {
			this._call(`users/${user_id}`,data,"PATCH")
			.then(res=>{
				resolve(res);
			})
			.catch(err=>{
				reject(`update ERROR: ${err}`);
			})
		})
	}
    create(data) {
        return new Promise((resolve,reject) => {
            var obj = {
                "user_metadata": {
                    "given_name"    : data.given_name,
                    "family_name"   : data.family_name,
                    "card_number"   : data.card_number,
                    "store_id"      : data.store_id,
                    "store_name"    : escape(data.store_name),
                    "is_lite"       : true,
                    "newsletter"    : "on",
                    "mobile"        : (data.mobile!=undefined) ? data.mobile:""
                },
                "name"        : `${data.given_name} ${data.family_name}`,
                "email_verified"  : true,
                "given_name"  : data.given_name,
                "family_name" : data.family_name,
                "email"       : data.email,
                "password"    : data.password,
                "connection"  : "IGARewards"
            }
            console.log("Sending:",obj);
            this._call("users",obj,"POST")
            .then(user=>{
                resolve(user);
            })
            .catch(err=>{
                reject(`Failed to create user: ${err}`);
            })
        });
    }
    async resetPassword(email) {
        let data = {
            "client_id": this.client_id,
            "email": email,
            "connection": "IGARewards" //process.env.AUTH0_connection
        };
        request("POST",this.client_domain,"/dbconnections/change_password",data,{
            "Content-type": "application/json"
        })
        .then(res=>{
            console.log(`Password Reset Sent: ${res}`);
        })
    }
}

module.exports = auth0;