const AWS = require('aws-sdk');
const fs = require('fs');
const stream = require('stream');
const { marshall, unmarshall } = require("@aws-sdk/util-dynamodb");
const { GlueClient, StartJobRunCommand, GetJobRunCommand, GetJobRunsCommand } = require("@aws-sdk/client-glue");
const { SFNClient, CreateActivityCommand, StartExecutionInput, SendTaskSuccessCommand } = require("@aws-sdk/client-sfn");
require('dotenv').config({ path: `${__dirname}/../.env` });

AWS.config.update({accessKeyId: `${process.env.AWS_KEY}`, secretAccessKey: `${process.env.AWS_SECRET}`,region: "ap-southeast-2"});

class s3 {
    #S = {};
    #params = {
        "Bucket": process.env.S3_BUCKET,
        "Key": ""
    }
    constructor(extend) {
         AWS.config.apiVersions = {
            s3: '2006-03-01',
            //signatureVersion: 'v4'
        };
        this.#S = new AWS.S3;

        extend = extend || {};
        for (var x in Object.keys(extend)) { 
            let k = Object.keys(extend)[x]; 
            this.#params[k] = extend[k]; 
        }
        console.log("awsAccess",process.env.AWS_KEY,process.env.AWS_SECRET)
    }
    setParams(o) {
        for (var x in Object.keys(o)) { 
            let k = Object.keys(o)[x]; 
            this.#params[k] = o[k]; 
        }
        return true;
    }
    async getFile(filename) {
        let getParams = {
            "Key": filename,
            "Bucket": this.#params.Bucket
        }
        try {
            var data = await this.#S.getObject(getParams).promise();
            return data.Body;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
    async putFile(filename,data,extend) {
        filename = (this.#params.Key) ? this.#params.Key + filename:filename;
        let putParams = {
            "Key": filename,
            "Bucket": this.#params.Bucket,
            "Body": data
        }
        if (extend) for (var i in extend) putParams[i] = extend[i];
        try {
            var data = await this.#S.putObject(putParams).promise();
            return data;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
    async list() {
        let listParams = {
            Bucket: this.#params.Bucket,
            Prefix: this.#params.Key
        }
        try {
            var data = await this.#S.listObjects(listParams).promise();
            return data;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
    getStream(filename,dest) {
        return new Promise((resolve,reject) => {
            let getParams = {
                "Key": filename,
                "Bucket": this.#params.Bucket
            }
            let wstream = fs.createWriteStream(dest);
            let rstream = this.#S.getObject(getParams).createReadStream();
            rstream.pipe(wstream)
            .on('close', () => {
                resolve(true)
            })
            .on('error',(err)=>{
                reject("getStream Error",err)
            })
        });
    }
    putStream(filename) {
        return new Promise((resolve,reject) => {
            var basename = filename.split("/");
            basename = basename[(basename.length - 1)]
            var rstream = fs.createReadStream(filename);
            rstream.pipe(this.uploadFromStream(basename))
            .on('end', () => {
                resolve(true)
            })
            .on('error',(err)=>{
                reject("putStream Error",err)
            })
        });
    }
    uploadFromStream(basename) {
        var pass = new stream.PassThrough();
      
        let putParams = {
            "Key": this.#params.Key + basename,
            "Bucket": this.#params.Bucket,
            "Body": pass
        }
        console.log("Uploading to:",putParams.Key);
        this.#S.upload(putParams, function(err, data) {
            if (err) console.log(err);
        });
      
        return pass;
    }
    async deleteFile(filename) {
        let delParams = {
            "Bucket": this.#params.Bucket,
            "Key": filename
        };
        try {
            await this.#S.deleteObject(delParams).promise();
            return true;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
}
class lambda {
    L = {};
    constructor() {
        this.L = new AWS.Lambda();
    }
    async invoke(func,params) {
        params = params || {};
        var p = {
            FunctionName: func,
            Payload: JSON.stringify(params)
        };
        try {
            var data = await this.L.invoke(p).promise();
            if (data.StatusCode == 200) {
                let payload = JSON.parse(data.Payload);
                return payload.body;
            }
            else return {};
        }
        catch (err) {
            console.log("AWS ERROR: ",err);
            return false;
        }
    }
}
class dynamo {
    #D = {};
    constructor() {
        this.#D = new AWS.DynamoDB({apiVersion: '2012-08-10'});
    }
    async insert(table,item) {
        let params = {
            TableName: table,
            Item: marshall(item)
        }
        //console.log("Params:",params);
        try {
            var data = await this.#D.putItem(params).promise();
            return data;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
    async update(table,key,changes) {
        let params = {
            TableName: table,
            Key: marshall(key),
            ReturnValues: "ALL_NEW",
            ExpressionAttributeNames: {},
            ExpressionAttributeValues: {},
            UpdateExpression: []
        }
        var i = 0;
        for (const [k, v] of Object.entries(changes)) {
            i++;
            let m = marshall({"Value": v})
            params.ExpressionAttributeNames[`#K${i}`] = k;
            params.ExpressionAttributeValues[`:v${i}`] = m.Value;
            params.UpdateExpression.push(`#K${i} = :v${i}`)
        }
        params.UpdateExpression = `SET ${params.UpdateExpression.join(", ")}`;

        try {
            //console.log("AWS Update:",params);
            var data = await this.#D.updateItem(params).promise();
            return data;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
    async get(table,key,attr) {
        let params = {
            TableName: table,
            Key: key
        }
        if (attr) params.ProjectionExpression = attr;
        try {
            var data = await this.#D.getItem(params).promise();
            if (data && data.Item) {
                let item = unmarshall(data.Item);
                return item;
            }
            else return false;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
    async query(table,key,val){
        try {
            var ExpressionAttributeValues = {}
            ExpressionAttributeValues[`:${key}`] = {'S': val}
            var params = {
                KeyConditionExpression: `${key} = :${key}`,
                ExpressionAttributeValues: ExpressionAttributeValues,
                TableName: table
            };
            var result = await this.#D.query(params).promise()
            var items = [];
            for (var i in result.Items) items.push(unmarshall(result.Items[i]))
            return items;
        } catch (error) {
            console.error(error);
        }
    }
    async contains(table,key,val){
        try {
            var statement = `SELECT * FROM "${table}" WHERE contains("${key}", '${val}')`
            var result = await this.#D.executeStatement({Statement: statement}).promise();
            var items = [];
            for (var i in result.Items) items.push(unmarshall(result.Items[i]))
            return items;
        } catch (error) {
            console.error(error);
        }
    }
    async fetchAll(table) {
        var results = [];
        let params = {
            "TableName": table
        }
        try {
            var data = await this.#D.scan(params).promise();
            for (var i in data.Items) results.push(unmarshall(data.Items[i]));
            return results;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
    async delete(table,key) {
        let params = {
            TableName: table,
            Key: key
        }
        console.log(params);
        try {
            var data = await this.#D.deleteItem(params).promise();
            return data
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
    async clear(table,fieldRef) {
        fieldRef = (fieldRef) ? fieldRef:'id';
        let params = {
            TableName: table,
            AttributesToGet: [fieldRef],
        };
        try {
            const rows = await this.#D.scan(params).promise();
            console.log(`Deleting ${rows.Items.length} records`);
            rows.Items.forEach(async function(element, i) {
                await this.#D.deleteItem({
                    TableName: table,
                    Key: element,
                }).promise();
            });
            return rows.Items.length
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
}
class ses {
    #S = {};
    constructor() {
        this.#S = new AWS.SES({apiVersion: '2014-11-06'});
    }
    async sendEmail(subject,to,msg,source,cc) {
        let params = {
            Destination: {
                ToAddresses: to
            },
            Message: {
                Body: {
                    Html: {
                        Charset: "UTF-8", 
                        Data: msg
                    }    
                },
                Subject: subject
            },
            ReplyToAddresses: [],
            ReturnPath: "",
            ReturnPathArn: "",
            Source: source,
            SourceArn: ""
        }
        if (cc) params.Destination.CcAddresses = cc
        try {
            await this.#S.sendEmail(params).promise();
            return true;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
}
class ssm {
    #S = {};
    constructor() {
        this.#S = new AWS.SSM({apiVersion: '2014-11-06'});
    }
    async set(key,value) {
        let params = {
            Name: key,
            Value: value,
            Overwrite: true,
            Type: 'String'
        };
        try {
            await this.#S.putParameter(params).promise();
            return true;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
    async get(key) {
        try {
            let res = await this.#S.getParameters({
                Names: [key]
            }).promise();
            console.log(res);
            return (res.Parameters[0]) ? res.Parameters[0]["Value"]:"";
        }
        catch (err) {
            console.log(err);
            if (err.code && err.code === 4010) return false // key does not exist.
        }
    }
}
class sns {
    #S = {};
    #TopicARN = "";
    constructor(arn) {
        this.#S = new AWS.SNS({apiVersion: '2010-03-31'});
        if (arn) this.#TopicARN = arn;
    }
    _setTopicARN(arn) {
        this.#TopicARN = arn;
    }
    async publish(subject,message,phone) {
        let params = {
            Message: (JSON.stringify(message)) ? JSON.stringify(message):message, 
            TopicArn: this.#TopicARN
        };
        if (phone) params.PhoneNumber = phone;
        if (subject) params.Subject = subject;
        try {
            await this.#S.publish(params).promise();
            return true;
        }
        catch (err) {
            console.log(err, err.stack);
            return false;
        }
    }
}
class apigateway {
    #A = {};
    constructor() {
        this.#A = new AWS.APIGateway({apiVersion: '2015-07-09'});
    }
    async postToClient(connectionId,message) {
        let params = {
            ConnectionId: connectionId,
            Data: message
        };
        let result = await this.#A.postToConnection(params).promise();
    }
}
class glue {
    #G = {};
    constructor() {
        this.#G = new GlueClient({ region: "ap-southeast-2" });
    }
    async createJob(name,command) {
        let params = {
            Name: name,
            Description: "",
            Role: "",
            DefaultArguments: {},
            Command: command
        }
        try {
            let res = await this.#G.createJob(params).promise();
            return res;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
    async startJob(name,args) {
        let params = {
            JobName: name
        }
        if (args != undefined) params.Arguments = args;
        try {
            console.log("Starting job",params);
            const command = new StartJobRunCommand(params);
            const data = await this.#G.send(command);
            return data;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
    async getJob(name,runId) {
        let params = {
            JobName: name,
            RunId: runId
        }
        try {
            console.log("Getting job",params);
            const command = new GetJobRunCommand(params);
            const data = await this.#G.send(command);
            return data;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
    async getJobs(name) {
        let params = {
            JobName: name
        }
        try {
            console.log("Starting job",params);
            const command = new GetJobRunsCommand(params);
            const data = await this.#G.send(command);
            return data;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
    async getJobRuns(name) {
        let params = {
            JobName: name,
            MaxResults: 100
        }
        try {
            let res = await this.#G.getJobRuns(params).promise();
            return res;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
}
class sfn {
    #S = {};
    constructor() {
        this.#S = new SFNClient({ region: "ap-southeast-2" });
    }
    async listMachines() {
        let params = {
            /** input parameters */
        }
        try {
            console.log("Listing Machines",params);
            const command = new ListStateMachinesCommand(params);
            const data = await this.#S.send(command);
            var machines = data.stateMachines;

            return machines; // [{"creationDate","name","stateMachineArn","type"},...]
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
    async createMachine() {
        let params = {
            /** input parameters */
        }
        try {
            console.log("Creating Activity",params);
            const command = new CreateActivityCommand(params);
            const data = await this.#S.send(command);
            return data;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
    async startMachine(arn,input) {
        input = (input) ? JSON.stringify(input):"";
        let params = {
            stateMachineArn: arn,
            input: input
        }
        try {
            console.log("Starting Activity",params);
            const command = new StartExecutionInput(params);
            const data = await this.#S.send(command);
            return data;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
    async sendSuccess(token,output) {
        input = (input) ? JSON.stringify(input):"";
        let params = {
            taskToken: token,
            output: output
        }
        try {
            console.log("Sending Success",params);
            const command = new SendTaskSuccessCommand(params);
            const data = await this.#S.send(command);
            return data;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
}
class sqs {
    #S = {};
    constructor() {
        this.#S = new AWS.SQS({apiVersion: '2012-11-05'});
    }
    async send(queue,message) {
        let params = {
            MessageBody: message,
            QueueUrl: queue
        }
        try {
            await this.#S.sendMessage(params).promise();
            return true;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
    async receive(queue) {
        let params = {
            QueueUrl: queue
        }
        try {
            let res = await this.#S.receiveMessage(params).promise();
            return res;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
    async delete(queue,receipt) {
        let params = {
            QueueUrl: queue,
            ReceiptHandle: receipt
        }
        try {
            await this.#S.deleteMessage(params).promise();
            return true;
        }
        catch (err) {
            console.log(err);
            return false;
        }
    }
}

module.exports = {
    Lambda: lambda,
    Dynamo: dynamo,
    SES: ses,
    SSM: ssm,
    SNS: sns,
    S3: s3,
    APIGateway: apigateway,
    Glue: glue,
    SFN: sfn,
    SQS: sqs
}