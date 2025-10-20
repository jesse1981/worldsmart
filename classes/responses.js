class Responses {
    _template = (data) => {
        return {
            headers: {
                'Content-Type': 'application/json',
                'Access-Control-Allow-Methods': '*',
                'Access-Control-Allow-Origin': '*',
            },
            statusCode: 200,
            body: JSON.stringify(data),
        }
    }
    res = (data,statusCode) => {
        data = data || {};
        let t = this._template(data);
        if (statusCode) t.statusCode = statusCode;
        return t;
    }
}

module.exports = new Responses;