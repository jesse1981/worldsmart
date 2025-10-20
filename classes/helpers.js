const axios = require('axios');
const fs = require('fs');
const https = require('https');
const {S3,SNS} = require('../classes/aws');
const auth0 = require('../classes/auth0');
require('dotenv').config({ path: `${__dirname}/../.env` });

const _objectMap = (object, mapFn) => {
    var results = [];
    for (var x in Object.keys(object)) results.push(mapFn(Object.keys(object)[x]));
    return results;
}
function timeout(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

class helpers {
    replaceSpecialChars = (str) => {
        return str.normalize('NFD').replace(/[\u0300-\u036f]/g, '') // Remove accents
            .replace(/([^\w]+|\s+)/g, '-') // Replace space and other characters by hyphen
            .replace(/\-\-+/g, '-')	// Replaces multiple hyphens by one hyphen
            .replace(/(^-+|-+$)/g, ''); // Remove extra hyphens from beginning or end of the string
    }
    _call = async (url,data,verb,headers,cert) => {
        process.env["NODE_TLS_REJECT_UNAUTHORIZED"] = 0;
        data = (data) ? data:{};
        headers = (headers) ? headers:{};
        verb = (verb) ? verb : "GET"
        let config = {
            method: verb,
            url: url
        };
        if (headers) config.headers = headers;
        if (verb!=="GET" && Object.keys(data).length !== 0) config.data = data;
        if (cert) {
            var httpsAgent = new https.Agent({
                pfx: fs.readFileSync(cert), 
                requestCert: true, 
                rejectUnauthorized: true,
                passphrase: 'Wsr'
            })
            config.httpsAgent = httpsAgent
        }
        try {
            console.log("_call",verb,url,data)
            let res = await axios(config);
            //if (res.status >= 200 && res.status < 300) await res.data;
            if (res.status > 299) { //else {
                console.log(`Call Failed:`,res);
            }
            return res
        } 
        catch (err) {
            return err;
        }
    }
    worldsmartAPI = async (o,user_id,created_at,log,attempts) => {
        attempts = (attempts) ? attempts:1;
        log = (log!=undefined) ? log:true;
        var sns = (process.env && process.env.notification_arn) ? new SNS(process.env.notification_arn):false,
            max_attempts = 0;
        var success_replies = [
            "Card already registered",
            "Successed"
        ];
        var failed_replies = [
            "Customer could not be found",
            "Customer card status is not valid",
            "Card number is not valid",
            "Card is not from IGARewards store",
            "Card does not exist",
            "Card is not valid to be registered",
            "Invalid input data"
        ]

        let host = (process && process.env && process.env.ws_host) ? process.env.ws_host:"www.myigacard.com.au/api/api/igarewards";
        var url = `https://${host}/IGARewardsCardInfoSync?`;
        var urlq = url + _objectMap(o,(key)=>{return `${key}=${o[key]}`}).join("&")
    
        var header = {
            "User-Agent" : "metcash/1.0.0",
            "Accept" : "*/*"
        }
        let key = (process && process.env && process.env.NODE_ENV) ? "WS_" + process.env.NODE_ENV + "_UPDATE":"WS_prod_UPDATE";
        header.Authorization = 'SmartRewards api-key="' + process.env[key] + '"';
    
        try {
            let res = await this._call(urlq,{},'GET',header);
            let body = await res.data;
            console.log("WSR LOG:",res.status,body);

            if (log) this.log_transfer(o.bhcode,o.cardnumber,created_at,'WSR',urlq,body);

            if (failed_replies.indexOf(body)>-1) {
                if (sns) await sns.publish("_submitAPI","Failed WSR Response (Yellow):" + body + "\r\n" + urlq)
                else console.log("Failed WSR Response (Yellow):" + body + "\r\n" + urlq)
            }
            if (success_replies.indexOf(body)==-1 && failed_replies.indexOf(body)==-1) {
                if (attempts <= max_attempts) {
                    attempts++;
                    console.log("Retrying WSR API",attempts,urlq,body)
                    await timeout(5000);
                    await this.worldsmartAPI(o,user_id,log,attempts)
                }
                else if (sns) await sns.publish("_submitAPI","Failed WSR Response (Red):" + body + "\r\n" + urlq)
                else console.log("Failed WSR Response (Red):" + body + "\r\n" + urlq)
            }

            // update auth0
            let env = (process && process.env && process.env.NODE_ENV) ? process.env.NODE_ENV:"prod",
                a = new auth0(env);
            await a._getToken();
            await a.update(user_id,{
                "app_metadata": {
                    "WSR_response": body,
                    "WSR_timestamp": new Date().toISOString()
                }
            });

            /*if (success_replies.indexOf(body)>-1) return true;
            return false;*/
            return body;
        }
        catch (err) {
            if (sns) await sns.publish("_submitAPI",err + urlq)
            console.log(err)
            return false;
        }
    }
    async sendUser(user,bhcode,log) {
        log = (log!=undefined) ? log:true;
        let given_name = user.given_name,
            family_name = user.family_name,
            user_id = String(user.user_id).split("|")[1],
            meta_prefix = (user.user_metadata.rewards_store_id) ? "rewards_":"supaclub_";
        if (user.user_metadata && user.user_metadata[`${meta_prefix}given_name`]) given_name = user.user_metadata[`${meta_prefix}given_name`];
        if (user.user_metadata && user.user_metadata[`${meta_prefix}family_name`]) family_name = user.user_metadata[`${meta_prefix}family_name`];

        // names - take 1st name
        given_name = (given_name != undefined && given_name != "") ? given_name.split(" ")[0]:given_name;
        family_name = (family_name != undefined && family_name != "") ? family_name.split(" ")[0]:family_name;

        //console.log("keys before",user.user_metadata,meta_prefix)
        let keys = ["card_number","mobile","pin","newsletter","charity_id"];
        for (var i in keys) {
            user.user_metadata[keys[i]] = (user.user_metadata[`${meta_prefix}${keys[i]}`]) ? user.user_metadata[`${meta_prefix}${keys[i]}`]:user.user_metadata[keys[i]];
        }
        //console.log("keys after",user.user_metadata,meta_prefix)

        let o = {
            "bhcode"        : escape(bhcode),
            "cardnumber"    : escape(user.user_metadata.card_number),
            "firstName"     : escape(given_name),
            "email"         : `${user_id}@igarewards.com` //escape(user.email)
        }
        if (family_name) { o.lastName = escape(family_name); }
        if (user.user_metadata.mobile)      { o.mobilephone = +escape(user.user_metadata.mobile); }
        if (user.user_metadata.pin)         { o.pin = +escape(user.user_metadata.pin); }
        if (user.user_metadata.newsletter)  { o.emailpromo = (user.user_metadata.newsletter == "off") ? 0:1; }
        if (user.user_metadata.charity_id)  { o.charityid = +escape(user.user_metadata.charity_id); }

        if (!o.cardnumber) { console.log("No card number for",user_id,o); return false; }

        let created_at = user.user_metadata.rewards_created_at || user.user_metadata.supaclub_created_at || user.created_at;

        return await this.worldsmartAPI(o,user.user_id,created_at,log);
    }
    log_transfer = async (bhcode,card_number,created_at,vendor,url,response) => {
        var fs = require('fs');
        var datetime = new Date();
        if (process.env && process.env.S3_BUCKET) {
            // Initialize
            var s3 = new S3;

            let s3Filename = `pos_transfer_logs/${datetime.toISOString().slice(0,10)}.csv`;

            let data = await s3.getFile(s3Filename);
                
            // write headers if file didn't exist
            data += (data) ? "":"datetime,bhcode,card_number,vendor,response\r\n";
                
            // Append to it
            data += `${datetime.toISOString()},${bhcode},${card_number},${vendor},${response}`;
            data += "\r\n";

            // Write to S3
            await s3.putFile(s3Filename,data);
        }
        else {
            fs.appendFileSync('./pos_transfer_logs.csv',`${datetime.toISOString()},${bhcode},${card_number},${created_at},${vendor},${response}\r\n`);
        }
    }
}

module.exports = new helpers