'use strict';
/**
 * שרת API לשעשועון חנוכה — גשר בין "מודול API" של ימות המשיח לבין דף המשחק.
 *
 *   טלפון ──► ימות המשיח ──► POST/GET /ivr ──► השרת ──► SSE /stream ──► דף המשחק
 *                                                  ▲
 *                              POST /game-state ───┘  (הדף מדווח איזו שאלה פעילה)
 *
 * אפס תלויות. דורש Node 18 ומעלה.
 *
 * משתני סביבה:
 *   PORT         פורט (ברירת מחדל 3000)
 *   ADMIN_KEY    מפתח ניהול. אם מוגדר, נדרש ב-/game-state, /answer וב-/stream
 *   IVR_SECRET   סוד משותף. אם מוגדר, ימות המשיח חייבת לשלוח secret=... (api_add_0=secret=...)
 *   LINE_NUMBER  מספר הקו (לתצוגה בלבד)
 *   HOLD_MS      זמן החזקת פנייה בהמתנה לשאלה הבאה (ברירת מחדל 15000)
 *   IDLE_MS      ניתוק מתקשר אחרי זמן בלי שאלה פעילה (ברירת מחדל שעתיים)
 */
const http = require('http');
const { URL } = require('url');
const fs = require('fs');
const path = require('path');

const PORT = Number(process.env.PORT) || 3000;
const ADMIN_KEY = process.env.ADMIN_KEY || '';
const IVR_SECRET = process.env.IVR_SECRET || '';
const LINE_NUMBER = process.env.LINE_NUMBER || '0772176399';

// אם קובץ המשחק נמצא ליד השרת, מגישים אותו גם כאתר הראשי.
// התמיכה בשם עם (1) נועדה לקובץ שהורד מהדפדפן ונוסף לו מספר אוטומטי.
const CLIENT_FILES = ['hanukkah-family-arena.html', 'hanukkah-family-arena(1).html'];
const clientPath = CLIENT_FILES.map((name) => path.join(__dirname, name)).find(fs.existsSync);
const clientHtml = clientPath ? fs.readFileSync(clientPath) : null;
const introVideoPath = path.join(__dirname, 'intro-video.mp4');

// ───────────── מצב המשחק (בזיכרון) ─────────────
const game = {
  questionNumber: 0,
  qSeq: 0,
  accepting: false,
  openSince: 0,     // מתי נפתחה הקבלה לאחרונה
  accumulated: 0,   // זמן קבלה מצטבר (לא סופר השהיות)
  players: null,    // מערך טלפונים רשומים (ספרות בלבד) או null אם לא דווח
  updatedAt: 0,
};
const answered = new Set(); // טלפונים שכבר ענו על השאלה הנוכחית
const answerRecords = new Map(); // טלפון -> אירוע התשובה; מאפשר שחזור למסך אחרי ניתוק SSE
const presence = new Map(); // טלפון -> {status, at}; נשמר גם לאחר ניתוק לצורך תצוגה למנהל

const elapsedMs = () =>
  game.accumulated + (game.accepting && game.openSince ? Date.now() - game.openSince : 0);

// ───────────── SSE ─────────────
const clients = new Set();
const backlog = []; // {id, data}  — לשחזור אחרי ניתוק (Last-Event-ID)
let lastEventId = 0;

function broadcast(payload) {
  const ev = { id: ++lastEventId, data: JSON.stringify(payload) };
  backlog.push(ev);
  if (backlog.length > 300) backlog.shift();
  for (const res of clients) res.write(`id: ${ev.id}\ndata: ${ev.data}\n\n`);
}
function setPresence(phone, status) {
  if (!phone) return;
  const previous = presence.get(phone);
  const item = { status, at: Date.now() };
  presence.set(phone, item);
  if (!previous || previous.status !== status) broadcast({ type: 'presence', phone, ...item });
}
setInterval(() => { for (const res of clients) res.write(': ping\n\n'); }, 20000).unref();

// ───────────── כלים ─────────────
const normPhone = (x) => {
  let d = String(x || '').replace(/\D/g, '');
  if (d.startsWith('972')) d = '0' + d.slice(3);
  return d;
};

function cors(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, x-admin-key');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
}

function send(res, code, body, type = 'application/json; charset=utf-8') {
  res.writeHead(code, { 'Content-Type': type });
  res.end(typeof body === 'string' ? body : JSON.stringify(body));
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on('data', (c) => {
      size += c.length;
      if (size > 100 * 1024) { reject(new Error('too large')); req.destroy(); return; }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}

function parseBody(raw, contentType) {
  if (!raw) return {};
  try {
    if ((contentType || '').includes('json')) return JSON.parse(raw);
    return Object.fromEntries(new URLSearchParams(raw));
  } catch { return {}; }
}

const adminOk = (req, url) =>
  !ADMIN_KEY || req.headers['x-admin-key'] === ADMIN_KEY || url.searchParams.get('key') === ADMIN_KEY;

// ───────────── נקודת הקצה של ימות המשיח ─────────────
// המתקשר נשאר על הקו לאורך כל המשחק:  שאלה ← תשובה ← המתנה ← שאלה הבאה ...
// כל הטקסטים בהקראה: בלי נקודה ובלי מקף בתוך טקסט (תווים שמורים בפרוטוקול).
const HOLD_MS = Number(process.env.HOLD_MS) || 15000;          // כמה זמן השרת "מחזיק" את הפנייה בהמתנה לשאלה הבאה
const IDLE_MS = Number(process.env.IDLE_MS) || 2 * 60 * 60 * 1000;
const CALL_TTL_MS = 12 * 60 * 60 * 1000;

const calls = new Map();      // ApiCallId -> {phone, pending, promptedQ, seq, idleSince, created}
const openWaiters = new Set();

function disconnectCall(callId) {
  const st = calls.get(callId);
  calls.delete(callId);
  if (st?.phone && ![...calls.values()].some((other) => other.phone === st.phone)) setPresence(st.phone, 'disconnected');
}

setInterval(() => {
  const old = Date.now() - CALL_TTL_MS;
  for (const [id, st] of calls) if (st.created < old) disconnectCall(id);
}, 10 * 60 * 1000).unref();

function waitForOpen(ms, req) {
  return new Promise((resolve) => {
    const w = {};
    const t = setTimeout(() => w.done(), ms);
    w.done = () => { clearTimeout(t); openWaiters.delete(w); resolve(); };
    openWaiters.add(w);
    req.on('close', w.done);
  });
}

const hangupWith = (text) => `id_list_message=t-${text}&go_to_folder=hangup`;

// שם,קיים,מקס,מין,זמן,השמעה,כוכבית,אפס,החלפה,מותר,ניסיונות,ריק,ערך,מקלדת,אישור
function readQuestion(n, qid, notice) {
  const intro = notice ? `t-${notice}.` : '';
  // מאפשרים לכל ספרה להגיע לשרת. במקרה של 5–9 השרת מחזיר בקשת read
  // חדשה עם מזהה ייחודי, ולכן אפשר להקיש מיד 1–4 גם תוך כדי הודעת התיקון.
  return `read=${intro}t-הקישו את מספר התשובה=Q${qid},no,1,1,20,No,yes,yes,,0123456789,3,,,,no`;
}
function readWait(st, text) {
  // הקשה ריקה מותרת (Ok) — היא פשוט מחזירה את הפנייה לשרת
  return `read=t-${text}=W${++st.seq},no,1,1,3,No,yes,yes,,1234,1,Ok,w,,no`;
}

async function handleIvr(params, req) {
  if (IVR_SECRET && params.secret !== IVR_SECRET) return hangupWith('שגיאת הרשאה');

  const callId = params.ApiCallId || params.ApiPhone || 'unknown';
  const phone = normPhone(params.ApiPhone);
  if (params.hangup === 'yes') { disconnectCall(callId); return 'noop=hangup'; }
  if (game.players && game.players.length && !game.players.includes(phone)) {
    return hangupWith('המספר שממנו חייגתם אינו רשום במשחק');
  }

  let st = calls.get(callId);
  if (!st) {
    st = { phone, pending: null, promptedQ: null, seq: 0, idleSince: Date.now(), created: Date.now() };
    calls.set(callId, st);
    setPresence(phone, 'connected');
  }
  // כל פנייה פעילה מהקו מאשרת מחדש שהמתקשר עדיין מחובר.
  setPresence(phone, 'connected');

  // 1) עיבוד ההקשה שהמתקשר הזין (אם הפנייה הזאת היא תשובה לשאלה)
  let notice = '';
  if (st.pending && st.pending.startsWith('Q')) {
    // הסיומת השלישית היא מספר ניסיון ייחודי, כדי שימות המשיח לא תחזיר
    // אוטומטית ערך ישן כאשר מבקשים להקיש שוב אחרי ספרה לא חוקית.
    const m = /^Q(\d+)_(\d+)(?:_(\d+))?$/.exec(st.pending);
    const val = params[st.pending];
    if (val !== undefined) {
      const entered = String(val).replace(/\D/g, '');
      const current = game.accepting && Number(m[1]) === game.questionNumber && Number(m[2]) === game.qSeq;
      if (!current) notice = game.accepting ? 'השאלה כבר הסתיימה' : 'ההקשה נסגרה';
      else if (answered.has(phone)) notice = 'כבר ענית על השאלה הזאת';
      else if (/^[1-4]$/.test(entered)) {
        const ans = entered;
        answered.add(phone);
        const payload = { type: 'answer', phone, digits: ans, answer: Number(ans), questionNumber: game.questionNumber, qSeq: game.qSeq, elapsedMs: elapsedMs(), at: Date.now() };
        answerRecords.set(phone, payload);
        broadcast(payload);
        notice = 'תשובתך נקלטה';
      }
      else {
        // ספרה שאינה 1–4 אינה נחשבת תשובה ואינה נועלת את השאלה.
        // מאפסים את סימון ההשמעה כדי לשלוח מיד בקשת הקשה חדשה לאותה שאלה.
        notice = 'בחירה לא חוקית';
        st.promptedQ = null;
      }
    }
  }
  st.pending = null;

  const isOpen = () => game.accepting && game.questionNumber > 0;
  const qidNow = () => `${game.questionNumber}_${game.qSeq}`;
  const promptIfNew = () => {
    if (!isOpen() || st.promptedQ === qidNow()) return null;
    st.promptedQ = qidNow(); st.idleSince = Date.now();
    if (answered.has(phone)) return null;                      // כבר ענה (למשל מחיבור קודם)
    const attemptId = `${qidNow()}_${++st.seq}`;
    st.pending = `Q${attemptId}`;
    return readQuestion(game.questionNumber, attemptId, notice);
  };

  // 2) יש שאלה חדשה פתוחה? שואלים מיד
  let r = promptIfNew();
  if (r) return r;

  // 3) הייתה הודעה למתקשר (נקלטה / נסגרה) — משמיעים ועוברים להמתנה
  if (notice) return readWait(st, `${notice}.t-ממתינים לשאלה הבאה`);

  // 4) המתנה: מחזיקים את הפנייה עד שנפתחת שאלה (או עד HOLD_MS)
  if (Date.now() - st.idleSince > IDLE_MS) { disconnectCall(callId); return hangupWith('אין כרגע שאלה פעילה, להתראות'); }
  if (!isOpen() || st.promptedQ === qidNow()) await waitForOpen(HOLD_MS, req);
  r = promptIfNew();
  if (r) return r;
  return readWait(st, 'ממתינים לשאלה הבאה');
}

// ───────────── ראוטר ─────────────
const server = http.createServer(async (req, res) => {
  cors(res);
  if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }

  const url = new URL(req.url, 'http://localhost');

  try {
    // ימות המשיח (GET או POST)
    if (url.pathname === '/ivr') {
      const raw = req.method === 'POST' ? await readBody(req) : '';
      const params = { ...Object.fromEntries(url.searchParams), ...parseBody(raw, req.headers['content-type']) };
      const answer = await handleIvr(params, req);
      console.log(`[ivr] ${params.ApiPhone || '?'} -> ${answer.slice(0, 60)}`);
      return send(res, 200, answer, 'text/plain; charset=utf-8');
    }

    // זרם אירועים לדף
    if (url.pathname === '/stream' && req.method === 'GET') {
      if (!adminOk(req, url)) return send(res, 401, { error: 'unauthorized' });
      res.writeHead(200, {
        'Content-Type': 'text/event-stream; charset=utf-8',
        'Cache-Control': 'no-cache, no-transform',
        Connection: 'keep-alive',
        'X-Accel-Buffering': 'no',
      });
      res.write('retry: 2000\n\n');
      res.write(`data: ${JSON.stringify({ type: 'presence-snapshot', people: [...presence].map(([phone, value]) => ({ phone, ...value })) })}\n\n`);
      res.write(`data: ${JSON.stringify({ type: 'answer-snapshot', questionNumber: game.questionNumber, qSeq: game.qSeq, answers: [...answerRecords.values()] })}\n\n`);
      const since = Number(req.headers['last-event-id']);
      if (Number.isFinite(since)) for (const ev of backlog) if (ev.id > since) res.write(`id: ${ev.id}\ndata: ${ev.data}\n\n`);
      clients.add(res);
      req.on('close', () => clients.delete(res));
      return;
    }

    // הדף מדווח על מצב השאלה
    if (url.pathname === '/game-state' && req.method === 'POST') {
      if (!adminOk(req, url)) return send(res, 401, { error: 'unauthorized' });
      const b = parseBody(await readBody(req), 'application/json');
      const n = Number(b.questionNumber) || 0;
      const seq = Number(b.qSeq) || 0;
      const accepting = !!b.isAcceptingAnswers;
      const now = Date.now();

      if (n !== game.questionNumber || seq !== game.qSeq) {   // שאלה חדשה / איפוס שאלה
        game.accumulated = 0; game.openSince = 0; game.accepting = false; answered.clear(); answerRecords.clear();
      }
      if (accepting && !game.accepting) game.openSince = now;
      if (!accepting && game.accepting) { game.accumulated += now - game.openSince; game.openSince = 0; }

      game.questionNumber = n; game.qSeq = seq; game.accepting = accepting; game.updatedAt = now;
      if (Array.isArray(b.players)) game.players = b.players.map(normPhone).filter(Boolean);
      if (game.accepting) for (const w of [...openWaiters]) w.done();   // מעירים מתקשרים שממתינים לשאלה
      return send(res, 200, { ok: true });
    }

    if (url.pathname === '/game-state' && req.method === 'GET') {
      return send(res, 200, {
        questionNumber: game.questionNumber,
        isAcceptingAnswers: game.accepting,
        answeredCount: answered.size,
        updatedAt: game.updatedAt,
      });
    }

    // הזרקת תשובה ידנית לבדיקות (curl)
    if (url.pathname === '/answer' && req.method === 'POST') {
      if (!adminOk(req, url)) return send(res, 401, { error: 'unauthorized' });
      const b = parseBody(await readBody(req), 'application/json');
      if (!b.phone || !b.digits) return send(res, 400, { error: 'phone and digits required' });
      broadcast({ phone: String(b.phone), digits: String(b.digits), elapsedMs: elapsedMs(), at: Date.now() });
      return send(res, 200, { ok: true });
    }

    if (url.pathname === '/health') return send(res, 200, { ok: true, clients: clients.size });

    if (url.pathname === '/intro-video.mp4' && fs.existsSync(introVideoPath)) {
      const size = fs.statSync(introVideoPath).size;
      const range = req.headers.range;
      if (range) {
        const match = /^bytes=(\d*)-(\d*)$/.exec(range);
        if (!match) { res.writeHead(416, { 'Content-Range': `bytes */${size}` }); return res.end(); }
        const start = match[1] ? Number(match[1]) : 0;
        const end = match[2] ? Math.min(Number(match[2]), size - 1) : size - 1;
        if (start > end || start >= size) { res.writeHead(416, { 'Content-Range': `bytes */${size}` }); return res.end(); }
        res.writeHead(206, { 'Content-Type': 'video/mp4', 'Content-Range': `bytes ${start}-${end}/${size}`, 'Accept-Ranges': 'bytes', 'Content-Length': end - start + 1, 'Cache-Control': 'public, max-age=3600' });
        return fs.createReadStream(introVideoPath, { start, end }).pipe(res);
      }
      res.writeHead(200, { 'Content-Type': 'video/mp4', 'Content-Length': size, 'Accept-Ranges': 'bytes', 'Cache-Control': 'public, max-age=3600' });
      return fs.createReadStream(introVideoPath).pipe(res);
    }

    if ((url.pathname === '/' || url.pathname === '/index.html') && clientHtml) {
      res.writeHead(200, {
        'Content-Type': 'text/html; charset=utf-8',
        'Cache-Control': 'no-cache',
        'X-Content-Type-Options': 'nosniff',
      });
      return res.end(clientHtml);
    }

    if (url.pathname === '/' || url.pathname === '/api-info') {
      return send(res, 200, `Hanukkah trivia API — line ${LINE_NUMBER}\nPOST /ivr (Yemot) | GET /stream (SSE) | POST /game-state | GET /health\n`, 'text/plain; charset=utf-8');
    }

    send(res, 404, { error: 'not found' });
  } catch (e) {
    console.error(e);
    if (!res.headersSent) send(res, 400, { error: String(e.message || e) });
  }
});

server.listen(PORT, () => console.log(`API listening on :${PORT}  (line ${LINE_NUMBER})`));
