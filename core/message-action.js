const DISCARD_REASON_PREFIX = 'phoneCallDiscardReason';

function normalizeCallDiscardReason(reason) {
  const name = typeof reason === 'string' ? reason : reason?._;
  if (typeof name !== 'string' || !name) return null;
  const short = name.startsWith(DISCARD_REASON_PREFIX) ? name.slice(DISCARD_REASON_PREFIX.length) : name;
  return short ? short.charAt(0).toLowerCase() + short.slice(1) : null;
}

// Turns an mtcute action value into JSON-safe data: Longs and bigints become strings,
// TL objects keep their constructor name, peers collapse to their id.
function plainActionValue(value, depth = 0) {
  if (value === null || value === undefined) return null;
  if (typeof value === 'bigint') return value.toString();
  if (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') return value;
  if (value instanceof Date) return value.toISOString();
  if (typeof value !== 'object' || depth > 3) return null;
  if (Array.isArray(value)) return value.map((item) => plainActionValue(item, depth + 1));
  if (typeof value.high === 'number' && typeof value.low === 'number' && typeof value.toString === 'function') {
    return value.toString();
  }
  if (value.id !== undefined && (value.type === 'user' || value.type === 'chat' || value.displayName !== undefined)) {
    return String(value.id);
  }
  const out = {};
  for (const [key, entry] of Object.entries(value)) {
    if (key === 'raw' || typeof entry === 'function') continue;
    const plain = plainActionValue(entry, depth + 1);
    if (plain !== null) out[key] = plain;
  }
  return Object.keys(out).length ? out : null;
}

// Summarizes a service-message action (call, pin, title change...). Returns null for
// regular messages. Calls get a fixed shape; other actions keep their own fields.
export function summarizeMessageAction(action, { isOutgoing = null } = {}) {
  if (!action || typeof action !== 'object' || typeof action.type !== 'string') {
    return null;
  }
  if (action.type === 'call') {
    const duration = Number(action.duration);
    return {
      type: 'call',
      direction: typeof isOutgoing === 'boolean' ? (isOutgoing ? 'outgoing' : 'incoming') : null,
      isVideo: Boolean(action.isVideo),
      duration: Number.isFinite(duration) ? duration : 0,
      reason: normalizeCallDiscardReason(action.reason),
    };
  }
  const summary = { type: action.type };
  for (const key of Object.keys(action)) {
    if (key === 'type' || key === 'raw') continue;
    const plain = plainActionValue(action[key]);
    if (plain !== null) summary[key] = plain;
  }
  return summary;
}

export function formatMessageAction(action) {
  if (!action) return '';
  if (action.type === 'call') {
    const kind = action.isVideo ? 'video call' : 'call';
    const parts = [action.direction ? `${action.direction} ${kind}` : kind];
    if (action.duration > 0) {
      const minutes = Math.floor(action.duration / 60);
      const seconds = action.duration % 60;
      parts.push(minutes ? `${minutes}m ${seconds}s` : `${seconds}s`);
    }
    if (action.reason && action.reason !== 'hangup') parts.push(action.reason);
    return `[${parts.join(', ')}]`;
  }
  return `[${action.type}]`;
}
