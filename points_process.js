const fs = require('fs');
const database = require('./classes/database');
require('dotenv').config({ path: `${__dirname}/.env` });

const db_config = {
    host: `${process.env.DB_SERV}`,
    user: `${process.env.DB_USER}`,
    password: `${process.env.DB_PASS}`,
    database: `${process.env.DB_NAME}`
};

async function go() {

    console.log("Database:",db_config)
    
    console.log("Ingesting Data...")
    var users = fs.readFileSync('./data/points.json').toString();
    if (users) users = JSON.parse(users);
    else users = [];

    // Get Stores
    console.log("Getting Stores...");
    var sql = `SELECT * FROM stores`,
        db_stores = new database(db_config),
        stores = await db_stores.query(sql),
        store_lookup = {};
    //stores.forEach(store => {
    for (var i in stores) {
        var store = stores[i];
        store_lookup[store.bhcode] = store.mcStoreId;
    };
    await db_stores.close();

    // Find Diffs
    console.log("Finding Diffs...")
    var sql = `SELECT * FROM registered_cards`,
        db = new database(db_config),
        db_users = await db.query(sql),
        db_lookup = {};
    await db.close();
    for (var i in db_users) {
        var user = db_users[i];
        db_lookup[user.cardNo] = user;
    };

    // Comparing
    console.log("Comparing...")
    var diff = [];
    for (var i in users) {
        var user = users[i];
        var db_user = db_lookup[user.CardNumber];
        if (!db_user || parseInt(db_user.points) != parseInt(user.Balance)) {
            diff.push(user);
        }
    };


    // Update Users
    console.log("Updating Users...")
    fs.appendFileSync('./data/points.sql','TRUNCATE TABLE wsr_points;\n');
    for (var i in diff) {
        if (i%10000===0) console.log((100/diff.length)*i,"percent done...",diff.length,i)
        let user = diff[i],
            sql =(store_lookup[user.BHCode]) ? `INSERT INTO wsr_points (store_id,card_number,points) VALUES (${store_lookup[user.BHCode]},'${user.CardNumber}',${user.Balance})`:"";
        
        fs.appendFileSync('./data/points.sql',sql+';\n');
    }
}

go();