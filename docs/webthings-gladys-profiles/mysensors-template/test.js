const assert = require('node:assert/strict');
const convert = require('./convert');
const cfg = { prefix: 'mysgw1-out', allowedIds:['12-6'],temperatureUnit:'F'};
assert.deepEqual(convert('mysgw1-out/12/6/1/0/0','68',cfg),{remote_id:'12-6',telemetry:{temperature_c:20}});
assert.deepEqual(convert('mysgw1-out/12/6/1/0/1','0',cfg),{remote_id:'12-6',telemetry:{humidity_pct:0}});
for(const [topic,p] of [['mysgw1-out/12/6/1/0/1','101'],['mysgw1-in/12/6/1/0/1','50'],['mysgw1-out/13/6/1/0/1','50'],['mysgw1-out/12/6/1/1/1','50'],['mysgw1-out/12/6/0/0/1','50'],['mysgw1-out/12/6/1/0/2','2'],['mysgw1-out/12/6/1/0/1','NaN']]) assert.equal(convert(topic,p,cfg),null);
console.log('9 mapping checks passed');
