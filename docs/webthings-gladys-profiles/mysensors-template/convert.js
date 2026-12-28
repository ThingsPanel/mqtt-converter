'use strict';
// Pure mapping helper; host supplies explicitly configured authorized identity.
function convert(topic, payload, config) {
  const prefix = config.prefix;
  if (typeof prefix !== 'string' || !prefix || /[+#]/.test(prefix) ||
      !topic.startsWith(prefix + '/')) return null;
  const parts = topic.slice(prefix.length + 1).split('/');
  if (parts.length !== 5 || !parts.every(p => /^(0|[1-9][0-9]{0,2})$/.test(p))) return null;
  const [node, child, command, ack, subtype] = parts.map(Number);
  if (node > 254 || child > 254 || command !== 1 || ack !== 0) return null;
  const identity = node + '-' + child;
  if (!config.allowedIds.includes(identity)) return null;
  if (typeof payload !== 'string' || !/^-?(?:\d+|\d+\.\d+)$/.test(payload)) return null;
  let n = Number(payload);
  if (!Number.isFinite(n)) return null;
  let key;
  if (subtype === 0) {
    key = 'temperature_c';
    if (config.temperatureUnit === 'F') n = (n - 32) * 5 / 9;
    else if (config.temperatureUnit !== 'C') return null;
    if (n < -100 || n > 100) return null;
  } else if (subtype === 1) {
    key = 'humidity_pct';
    if (n < 0 || n > 100) return null;
  } else if (subtype === 2) {
    key = 'status';
    if (n !== 0 && n !== 1) return null;
  } else return null;
  return { remote_id: identity, telemetry: { [key]: n } };
}
if (typeof module !== 'undefined') module.exports = convert;
