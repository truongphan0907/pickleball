// Pickleball LHC – API đồng bộ dữ liệu chung cho cả nhóm.
// Chạy trên Vercel, lưu vào Upstash Redis (Vercel → Storage → Upstash Redis → Connect Project).
// Dữ liệu là một danh sách sự kiện chỉ thêm vào (append-only): không ai ghi đè được dữ liệu của ai.

const URL_ = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
const KEY = process.env.PB_KEY || 'pickleball-lhc:events';
const TYPES = ['player', 'player-off', 'names-default', 'match', 'del', 'undel', 'reset', 'unreset'];
const str = (v, n = 40) => typeof v === 'string' && v.trim().length > 0 && v.length <= n;
// Kiểm tra kỹ từng loại sự kiện để dữ liệu lỗi không làm hỏng app của cả nhóm
function valid(ev) {
  if (!ev || typeof ev !== 'object' || !TYPES.includes(ev.type) || !str(ev.eid, 60)) return false;
  if (JSON.stringify(ev).length > 2000) return false;
  if (ev.by != null && !str(ev.by)) return false;
  switch (ev.type) {
    case 'player': return str(ev.id) && str(ev.name);
    case 'player-off': return str(ev.id);
    case 'match': {
      const pair = (a) => Array.isArray(a) && a.length === 2 && a.every((x) => str(x));
      return str(ev.id) && pair(ev.A) && pair(ev.B) && ['A', 'B'].includes(ev.win) && new Set([...ev.A, ...ev.B]).size === 4;
    }
    case 'del': case 'undel': return str(ev.mid);
    case 'unreset': return str(ev.rid, 60);
    default: return true;
  }
}
const DUP_MS = 15 * 60 * 1000; // cùng 2 cặp trong 15 phút = nghi trùng

async function redis(cmd) {
  const r = await fetch(URL_, {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + TOKEN, 'Content-Type': 'application/json' },
    body: JSON.stringify(cmd),
  });
  const j = await r.json();
  if (j.error) throw new Error(j.error);
  return j.result;
}

// Cùng đội hình: 2 cặp giống hệt nhau (không tính đội nào bên nào). Xoay cặp với cùng 4 người KHÔNG bị coi là trùng.
const key4 = (e) => [[...e.A].map(String).sort().join('+'), [...e.B].map(String).sort().join('+')].sort().join(' vs ');

function findDup(events, ev) {
  const live = new Map();
  for (const e of events) {
    if (e.type === 'match') live.set(e.id, e);
    else if (e.type === 'del') live.delete(e.mid);
    else if (e.type === 'reset') live.clear();
  }
  const k = key4(ev);
  for (const m of live.values()) {
    if (m.id !== ev.id && key4(m) === k && Math.abs((m.t || 0) - (ev.t || 0)) < DUP_MS) return m;
  }
  return null;
}

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  if (!URL_ || !TOKEN) return res.status(503).json({ error: 'not_configured' });
  try {
    if (req.method === 'GET') {
      const since = Math.max(0, parseInt((req.query && req.query.since) || '0', 10) || 0);
      const total = await redis(['LLEN', KEY]);
      const raw = since < total ? await redis(['LRANGE', KEY, since, -1]) : [];
      return res.status(200).json({ since, total, events: raw.map((s) => JSON.parse(s)) });
    }
    if (req.method === 'POST') {
      let b = req.body;
      if (typeof b === 'string') b = JSON.parse(b || '{}');
      const ev = b && b.event;
      if (!valid(ev)) return res.status(400).json({ error: 'bad_event' });
      if (typeof ev.t !== 'number' || !isFinite(ev.t)) ev.t = Date.now();

      const recent = (await redis(['LRANGE', KEY, -400, -1])).map((s) => JSON.parse(s));
      if (recent.some((e) => e.eid === ev.eid)) return res.status(200).json({ ok: true, again: true }); // gửi lại do mạng chập chờn
      if (ev.type === 'match' && !b.force) {
        const dup = findDup(recent, ev);
        if (dup) return res.status(409).json({ error: 'duplicate', dup });
      }
      const n = await redis(['RPUSH', KEY, JSON.stringify(ev)]);
      return res.status(200).json({ ok: true, total: n });
    }
    res.setHeader('Allow', 'GET, POST');
    return res.status(405).json({ error: 'method' });
  } catch (e) {
    return res.status(500).json({ error: String((e && e.message) || e) });
  }
};
