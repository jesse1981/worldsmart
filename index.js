const r = require('./classes/responses');
const h = require('./classes/helpers');
const {Lambda} = require('./classes/aws');
const fs = require('fs');
const database = require('./classes/database');
require('dotenv').config({ path: `${__dirname}/../.env` });

const db_config = {
    host: "pimv2-cluster.cluster-cutausuqvana.ap-southeast-2.rds.amazonaws.com", //process.env.DB_SERV,
    user: process.env.DB_USER,
    password: process.env.DB_PASS,
    database: process.env.DB_NAME
};

module.exports.handler = {
    charities_refresh: async event => {
        var db = new database(db_config),
            res = {},
            url = `https://${process.env.ws_host}/IGARewardsCharitySync?guid=${process.env.ws_guid}`,
            header = {
                "User-Agent" : "metcash/1.0.0",
                "Accept" : "*/*"
            },
            result = {
                msg: "Sync Successful",
                statusCode: 200
            };
        let key = "WS_" + process.env.NODE_ENV + "_LIST";
        header.Authorization = 'SmartRewards api-key="' + process.env[key] + '"'
        
        try {
            res = await h._call(url,{},"GET",header);//,"./keys/test.myigacard.com.au.pfx");
            if (res.status === 200) {
                let json = await res.data;
                await db.query(`TRUNCATE TABLE worldsmart_charities`);

                for (let i = 0; i < json.length; i++) {
                    let store = json[i],
                        bh_code = store.StoreNumber,
                        store_name = store.StoreName
                    for (let j = 0; j < store.Charities.length; j++) {
                        let charity = store.Charities[j],
                            charity_name = charity.CharityName,
                            charity_id = charity.CharityID;
                        if (charity_name.toLowerCase().indexOf("do not use") > -1 ||
                            charity_name.toLowerCase().indexOf("default") > -1) continue;
                        await db.query(`INSERT INTO worldsmart_charities (bh_code,store_name,charity_id,charity_name) VALUES (?,?,?,?)`, [bh_code, store_name, charity_id, charity_name]);
                    }
                }

                return r.res(result);
            }
            else {
                if (res.response.status === undefined) {
                    result.statusCode = 500;
                    result.msg = `Sync Exception: ${res.cause}`;
                }
                else {
                    result.statusCode = res.response.status;
                    result.msg = "Sync Failed: ";
                    result.msg += res.response.statusText;
                }
                console.log(result);
                return r.res(result,result.statusCode);
            }
        }
        catch (e) {
            result.statusCode = res.status;
            result.msg = `Sync Failed (Exception): ${e}`;
            console.log(result);
            return r.res(result,500);
        }
    },
    charities_list: async event => {
        var db = new database(db_config);
        let store_id = (event.queryStringParameters && event.queryStringParameters.store_id) ? parseInt(event.queryStringParameters.store_id) : (event.store_id) ? parseInt(event.store_id) : 0;
        try {
            let sql = `SELECT s.mcStoreId as store_id,
                              s.name as store_name,
                              c.charity_id,
                              c.charity_name
                      FROM worldsmart_charities c
                      INNER JOIN stores s ON c.bh_code = s.bhcode`;
            if (store_id > 0) sql += ` WHERE s.mcStoreId = ${store_id}`;
            console.log("Query: " + sql);
            let res = await db.query(sql)
            
            return res;
        }
        catch (e) {
            console.log(e);
            return r.res({msg: "List Failed"},500);
        }
    },
    customer_update: async event => {
        if (process.env && process.env.NODE_ENV) console.log("--START--",event)
        var db = new database(db_config);
        var user = {},
            res = {},
            r = "",
            ReceiptHandle = "";
        if (event.body) user = JSON.parse(event.body);
        else if (event.Records) {
            ReceiptHandle = event.Records[0].receiptHandle;
            let json_string = String(event.Records[0].body).replace(/\\/g,"");
            json_string = json_string.substring(1,json_string.length - 1);
            console.log("JSON_String:",json_string)
            user = JSON.parse(json_string);
        }
        else user = event;
        //console.log("User:",user)

        try {
            let sql = "SELECT bhcode FROM stores WHERE mcStoreId = ?",
                store_id = 0;
            if (user.user_metadata && user.user_metadata.rewards_store_id)  store_id = user.user_metadata.rewards_store_id;
            else if (user.user_metadata && user.user_metadata.supaclub_store_id)     store_id = user.user_metadata.supaclub_store_id;
            else if (user.user_metadata && user.user_metadata.store_id)     store_id = user.user_metadata.store_id;
            else if (user.store_id)                                         store_id = user.store_id;
            res = await db.query(sql,[store_id])
            await db.close();

            if (res.length === 0) {
                console.log("Store does not exist / non-WSR")
                return false;
            }
        }
        catch (e) {
            console.log("DB Error:",e)
            return false;
        }

        try {
            r = await h.sendUser(user,res[0].bhcode) // returns true/false
        }
        catch (e) {
            console.log("Send User Error:",e)
            return false;
        }

        if (ReceiptHandle) {
            const {SQS} = require('./classes/aws');
            let params = {
                    QueueUrl: process.env.SQS_URL,
                    ReceiptHandle: ReceiptHandle
                },
                sqs = new SQS();
            await sqs.delete(params.QueueUrl,params.ReceiptHandle);
        }

        //process.exit(0)
        return r;
    },
    resolve_failures: async event => {
        if (process.env && process.env.NODE_ENV) console.log("--START--",event)

        const auth0 = require('./classes/auth0');
        var db = new database(db_config);

        console.log("Init...")
        let env = (process && process.env && process.env.NODE_ENV) ? process.env.NODE_ENV:"prod",
            a0 = new auth0(env),
            sql = "SELECT mcStoreId as store_id,bhcode FROM stores",
            res = await db.query(sql),
            store_id = 0,
            stores = {};

        await db.close();
        res.map(x => { stores[x.store_id] = x.bhcode });
        await a0._getToken();

        console.log("Fetching Users...")
        let users = await a0.users(`_exists_:app_metadata.WSR_response AND NOT app_metadata.WSR_response:"Successed"`);
        if (users.length === 0) {
            console.log("No Failures")
            return;
        }

        console.log("Sending Users...")
        for (var i in users) {
            let user = users[i];

            if (user.user_metadata && user.user_metadata.rewards_store_id)  store_id = user.user_metadata.rewards_store_id;
            else if (user.user_metadata && user.user_metadata.supaclub_store_id)     store_id = user.user_metadata.supaclub_store_id;
            else if (user.user_metadata && user.user_metadata.store_id)     store_id = user.user_metadata.store_id;
            else if (user.store_id)                                         store_id = user.store_id;

            if (stores[store_id]) await h.sendUser(user,stores[store_id])
        }
    },
    store_refresh: async event => {
        process.env.NODE_TLS_REJECT_UNAUTHORIZED = "0";
        
        const auth0 = require('./classes/auth0');

        let env = (process && process.env && process.env.NODE_ENV) ? process.env.NODE_ENV:"prod";
        //let focus = require('./focus.json');

        var a0 = new auth0(env),
            db = new database(db_config);
        await a0._getToken();

        // Fetch stores/bh_code
        let sql = `SELECT bhcode FROM stores WHERE mcStoreId = ?`,
            db_res = await db.query(sql,event.store_id),
            bhcode = (db_res && db_res[0]) ? parseInt(db_res[0]["bhcode"]):0

        if (!bhcode) {
            console.log("Store does not exist / non-WSR")
            return false;
        }
        await db.close();

        // Fetch users
        var failedOnly = (false) ? " AND NOT app_metadata.WSR_response:\"Successed\"":"";
        const users = await a0.users(`user_metadata.rewards_store_id:"${String(event.store_id)}"${failedOnly}`);

        console.log("Users:",users.length)

        for (var i in users) {
            //console.log("user:",users[i])
            //if (users[i].user_metadata && focus.indexOf(users[i].user_metadata.rewards_card_number) > -1)
                await h.sendUser(users[i],bhcode,true)
        }
        console.log("Done",users.length)
    },
    points_refresh: async event => {
        const {S3} = require('./classes/aws');
        var s3 = new S3();

        var url = `https://${process.env.ws_host}/IGARewardsPointsBalanceSync?guid=${process.env.WSR_POINTS_GUID}`;
        let auth_key = (process && process.env && process.env.NODE_ENV) ? "WS_" + process.env.NODE_ENV + "_UPDATE":"WS_prod_UPDATE"; // use same as customer sync
        var headers = {
            "Authorization": `SmartRewards api-key="${process.env[auth_key]}"`
        };
        console.log("Getting Data...",url,headers);
        try {
            if (true) {
                var response = await h._call(url,null,'GET',headers),
                    status = response.status,
                    jsn = response.data;
            }
            else {
                var jsn = JSON.parse(fs.readFileSync("./data/points.json")),
                    status = 200;
            }

            // Download Previous
            if (false) {
                try {
                    console.log("Downloading Previous...")
                    var prev = await s3.getFile("data/wsr-point-sync.json");
                    if (prev) prev = JSON.parse(prev);
                    else prev = [];
                }
                catch (e) {
                    console.log("Failed to download previous: ",e)
                    var prev = [];
                }
            }
            else {
                var prev = [];
            }

            try {
                console.log("Uploading Current...")
                fs.writeFileSync("/tmp/wsr-point-sync.json",JSON.stringify(jsn));
                s3.setParams({"Key": "data/"})
                let res = await s3.putStream("/tmp/wsr-point-sync.json");
                console.log("Upload Result:",res)
            }
            catch (e) {
                console.log("Failed to upload new: ",e)
            }

            // Compare
            var diff = [];
            
            //jsn.forEach(user => {
            for (var i in jsn) {
                var user = jsn[i];
                var prev_user = prev.find(x => x.CardNumber === user.CardNumber);
                if (!prev_user || prev_user.Balance != user.Balance) diff.push(user);
            };
        }
        catch (err) {
            var msg = `WSR Point Sync Failed (https): ${err})`;
            console.log(msg)
            await db.close();
            return;
        }
            
        if (status === 200) {
            // Get Stores
            console.log("Getting Stores...");
            var sql = `SELECT * FROM stores`;
            let db_stores = new database(db_config);
            var stores = await db_stores.query(sql);
            var store_lookup = {};
            //stores.forEach(store => {
            for (var i in stores) {
                var store = stores[i];
                store_lookup[store.bhcode] = store.mcStoreId;
            };
            await db_stores.close();


            // Update Users
            for (var i in diff) {
                let user = diff[i],
                    sql = `UPDATE registered_cards 
                            SET points = ? 
                            WHERE cardNo = ?
                              AND store_id = ?`;
                              
                let db = new database(db_config);
                await db.query(sql,[
                    user.Balance,
                    user.CardNumber,
                    store_lookup[user.BHCode]
                ])
                await db.close();
            }
        }
        else {
            var msg = `WSR Point Sync Failed (${status}): ${response})`;
            console.log(msg)
        }
    },
    export_registered: async event => {
        const auth0 = require('./classes/auth0');

        let env = (process && process.env && process.env.NODE_ENV) ? process.env.NODE_ENV:"prod",
            a0 = new auth0(env),
            db = new database(db_config);
        await a0._getToken();

        // Fetch Worldsmart Stores
        let sql = ` SELECT s.mcStoreId as mcStoreId, bhcode
                    FROM stores s
                    INNER JOIN pos_providers p ON s.pos_provider = p.id
                    WHERE bhcode IS NOT NULL
                      AND bhcode != ""
                      AND p.name = "Worldsmart"`;
        let stores = await db.query(sql);
        await db.close();

        // Export
        //let store_query = stores.map(x => { return `user_metadata.rewards_store_id:"${x.mcStoreId}"` }).join(" OR ");
        fs.appendFileSync("./registered.csv",`mcStoreId,cardNo,points,createdAt,updatedAt,bhcode\n`);
        for (var i in stores) {
            console.log(i,"of",stores.length,"-",stores[i].mcStoreId)
            let store_query = `user_metadata.rewards_store_id:"${stores[i].mcStoreId}"`
            console.log("Query:",store_query)
            let users = await a0.users(store_query);
            console.log("Length:",users.length)

            fs.appendFileSync("./registered.csv",
                users.map(x => { 
                    let points = (x.user_metadata.rewards_points) ? x.user_metadata.rewards_points:0;
                    return `${x.user_metadata.rewards_store_id},${x.user_metadata.rewards_card_number},${points},${x.created_at},${x.updated_at},${stores[i].bhcode}` + "\n" 
                }).join(""));
        }
    },
    register_batch: async event => {
        process.env.NODE_TLS_REJECT_UNAUTHORIZED = "0";
        const auth0 = require('./classes/auth0');

        console.log("Init...",event)

        let cards = [],
            env = (process && process.env && process.env.NODE_ENV) ? process.env.NODE_ENV:"prod",
            a0 = new auth0(env),
            result = {};
        await a0._getToken();

        if (event && event.cards) cards = event.cards
        else if (event && event.body) cards = JSON.parse(event.body).cards;

        for (var i in cards) {
            let card_number = String(cards[i]).trim(),
                user = await a0.users(`user_metadata.rewards_card_number:"${card_number}"`);
            if (user.length === 1) { let r = await module.exports.handler.customer_update(user[0]); result[card_number] = r; }
            else if (user.length > 1)   {                                                           result[card_number] = "Multiple Found"; }
            else if (user.length === 0) {                                                           result[card_number] = "Not Found"; }
        }

        return result;
    },
    audit_sync: async event => {
        process.env.NODE_TLS_REJECT_UNAUTHORIZED = "0";

        const auth0 = require('./classes/auth0');
        var env = (process && process.env && process.env.NODE_ENV) ? process.env.NODE_ENV:"prod",
            a0 = new auth0(env);
        await a0._getToken();

        // Fetch Users
        console.log("Fetching Users...")
        let today = new Date();
        let yesterday = new Date(today);
        yesterday.setDate(yesterday.getDate() - 1);
        let users = await a0.users(`_exists_:app_metadata.WSR_response AND NOT app_metadata.WSR_response:"Successed" AND updated_at:[${yesterday.toISOString()} TO ${today.toISOString()}]`);
        if (users.length === 0) {
            console.log("No Failures")
            return;
        }

        // Parse Users
        let responses = {};
        for (var i in users) {
            let user = users[i];
    
            if (!user.app_metadata.WSR_response) continue;
            let response = user.app_metadata.WSR_response ;
            if (!responses[response]) responses[response] = {
                users: []
            };
            responses[response].users.push({
                card_number: user.user_metadata.rewards_card_number,
                store_id: user.user_metadata.rewards_store_id
            });
        }

        // Format body
        let buffer = "<h1>WSR Audit</h1>";
        for (var r in responses) {
            buffer += `<h2>${r}</h2>
                <table>
                    <thead>
                        <tr>
                            <th>Store ID</th>
                            <th>Card Number</th>
                        </tr>
                    </thead>
                    <tbody>`
            for (var u in responses[r].users) {
                buffer += `<tr>
                    <td>${responses[r].users[u].store_id}</td>
                    <td>${responses[r].users[u].card_number}</td>
                </tr>`
            }
            buffer += '</tbody></table>'
        }

        // Send it
        let l = new Lambda,
            recipients = [
                "digital.channels@metcash.com",
                "jesse.bryant@metcash.com",
                "paul.alvares@metcash.com"
            ]
        for (var i in recipients) {
            await l.invoke('spark-mailer', {
                "to": recipients[i],
                "subject": "WSR Audit",
                "body": buffer
            });
        }
    }
}