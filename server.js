'use strict';

const path = require('node:path');
const fs = require('node:fs');
const os = require('node:os');
const crypto = require('node:crypto');
const { spawn } = require('node:child_process');
require('dotenv').config({ path: path.join(__dirname, '.env'), quiet: true });
const express = require('express');

// ─── config ──────────────────────────────────────────────────────────────────
const PORT = parseInt(process.env.PORT, 10) || 3000;
const HOST = process.env.HOST || '127.0.0.1'; // set HOST=0.0.0.0 to expose on the network
const PASSWORD = process.env.DASHBOARD_PASSWORD || '';
const HARD_MAX_CONCURRENCY = 2;
const MAX_CONCURRENCY = Math.min(
  HARD_MAX_CONCURRENCY,
  Math.max(1, parseInt(process.env.MAX_CONCURRENCY, 10) || 1),
);
const RUNS_DIR = path.join(__dirname, 'runs');
const KILL_GRACE_MS = 10_000;
const LOG_TAIL_BYTES = 64 * 1024;
const LOG_CHUNK_BYTES = 1024 * 1024;
// A run whose log stays silent this long is treated as hung: killed and marked failed.
// It is a silence limit, not a total limit, because a healthy full sweep can take hours.
const STALL_MS = (parseFloat(process.env.RUN_STALL_TIMEOUT_MIN) || 30) * 60_000;
const STALL_CHECK_MS = Math.min(15_000, STALL_MS / 4);
const SUITES = ['realfoot', 'realbody', 'realook', 'realhand'];
const DEFAULT_SUITE = 'realfoot';

// RUNNER_PATH wins; otherwise a copy next to server.js, then ~/test-qa.
// The runner imports `playwright`, which Node resolves from the runner's own folder.
const LOCAL_RUNNER = path.join(__dirname, 'auto-qa-runner.mjs');
const RUNNER_PATH = process.env.RUNNER_PATH
  ? path.resolve(__dirname, process.env.RUNNER_PATH)
  : fs.existsSync(LOCAL_RUNNER)
    ? LOCAL_RUNNER
    : path.join(os.homedir(), 'test-qa', 'auto-qa-runner.mjs');

if (!PASSWORD) {
  console.error('✗ DASHBOARD_PASSWORD is not set. Copy .env.example to .env and set it.');
  process.exit(1);
}
fs.mkdirSync(RUNS_DIR, { recursive: true });

// Does the runner act on a suite? Read from its source so that --suite starts being
// passed, and the other scanners become selectable, once the runner adds it.
function runnerSuiteSupport() {
  let source = '';
  try { source = fs.readFileSync(RUNNER_PATH, 'utf8'); } catch { /* reported when a run is created */ }
  const flag = /['"`]--suite['"`]/.test(source);
  return { flag, any: flag || source.includes('QA_SUITE') };
}

// ─── run store: in-memory map, persisted as runs/<id>/meta.json ──────────────
const runs = new Map();     // id → meta
const queue = [];           // ids waiting, first in first out
const children = new Map(); // id → ChildProcess; its size is the number of used slots
let shuttingDown = false;

const runDir = (id) => path.join(RUNS_DIR, id);

function saveMeta(meta) {
  const file = path.join(runDir(meta.id), 'meta.json');
  fs.writeFileSync(`${file}.tmp`, JSON.stringify(meta, null, 2));
  fs.renameSync(`${file}.tmp`, file);
}

// If the server was killed outright, its runner may still be going (it has its own process
// group). Kill it, or the next run would exceed the concurrency cap. The command line is
// checked first because the pid may have been reused since.
function killOrphan(meta) {
  if (!meta.pid) return;
  try {
    if (!fs.readFileSync(`/proc/${meta.pid}/cmdline`, 'utf8').split('\0').includes(runDir(meta.id))) return;
    process.kill(-meta.pid, 'SIGKILL');
    console.warn(`⚠ killed leftover runner of ${meta.id}`);
  } catch { /* not running */ }
}

// Explains in the log itself why it ends early.
function appendLog(id, line) {
  try { fs.appendFileSync(path.join(runDir(id), 'run.log'), `\n[dashboard ${new Date().toISOString()}] ${line}\n`); } catch { /* folder gone */ }
}

function loadRuns() {
  for (const entry of fs.readdirSync(RUNS_DIR, { withFileTypes: true })) {
    if (!entry.isDirectory()) continue;
    try {
      const meta = JSON.parse(fs.readFileSync(path.join(RUNS_DIR, entry.name, 'meta.json'), 'utf8'));
      if (meta.id !== entry.name) continue;
      runs.set(meta.id, meta);
      if (meta.status === 'queued' || meta.status === 'running') {
        killOrphan(meta);
        meta.status = 'interrupted';
        meta.error = 'The server stopped before this run finished';
        meta.progress = parseProgress(logTail(meta.id));
        appendLog(meta.id, `Interrupted: ${meta.error}`);
        meta.finishedAt = new Date().toISOString();
        saveMeta(meta);
      }
    } catch (e) {
      console.warn(`⚠ skipping runs/${entry.name}: ${e.message}`);
    }
  }
}

// ─── input ───────────────────────────────────────────────────────────────────
const slugify = (s) =>
  String(s).toLowerCase().replace(/[^a-z0-9]+/g, '-').slice(0, 60).replace(/^-+|-+$/g, '');

function parseRunRequest(body) {
  const { url, slug, dedupe, suite = DEFAULT_SUITE } = body || {};
  let parsed;
  try { parsed = new URL(String(url || '').trim()); } catch { return { error: 'url must be a valid URL' }; }
  if (!['http:', 'https:'].includes(parsed.protocol)) return { error: 'url must use http or https' };
  if (!SUITES.includes(suite)) return { error: `suite must be one of: ${SUITES.join(', ')}` };
  const givenSlug = slug == null || slug === '' ? null : slugify(slug);
  if (givenSlug === '') return { error: 'slug must contain letters or digits' };
  return {
    suite,
    url: parsed.href,
    slug: givenSlug,
    folderSlug: givenSlug || slugify(parsed.hostname.replace(/^www\./, '').split('.')[0]) || 'store',
    dedupe: dedupe === true || dedupe === 'true',
  };
}

function createRun({ suite, url, slug, folderSlug, dedupe }) {
  const now = new Date().toISOString();
  const base = `${folderSlug}-${now.replace(/[^0-9a-z]+/gi, '-').toLowerCase()}`;
  let id = base;
  for (let n = 2; ; n++) {
    try { fs.mkdirSync(runDir(id)); break; } catch (e) {
      if (e.code !== 'EEXIST') throw e;
      id = `${base}-${n}`;
    }
  }
  const meta = {
    id, suite, suiteApplied: null, url, slug, dedupe, status: 'queued', outcome: null, summary: null,
    createdAt: now, startedAt: null, finishedAt: null,
    pid: null, exitCode: null, signal: null, error: null, progress: null,
  };
  fs.writeFileSync(path.join(runDir(id), 'run.log'), '');
  saveMeta(meta);
  runs.set(id, meta);
  queue.push(id);
  pump();
  return meta;
}

// ─── queue ───────────────────────────────────────────────────────────────────
function pump() {
  while (!shuttingDown && children.size < MAX_CONCURRENCY && queue.length) {
    const meta = runs.get(queue.shift());
    try { startRun(meta); } catch (e) { // e.g. its folder was deleted: fail this run, keep the queue moving
      meta.status = 'failed';
      meta.error = `Could not start: ${e.message}`;
      meta.finishedAt = new Date().toISOString();
      try { saveMeta(meta); } catch { console.error(`✗ ${meta.id}: ${meta.error}`); }
    }
  }
}

function startRun(meta) {
  const dir = runDir(meta.id);
  const args = [RUNNER_PATH, meta.url];
  if (meta.dedupe) args.push('--dedupe');
  if (meta.slug) args.push('--slug', meta.slug);
  args.push('--out-dir', dir);
  const suiteSupport = runnerSuiteSupport();
  if (suiteSupport.flag) args.push('--suite', meta.suite);
  // false = the runner has no suite support, so this was a footwear audit whatever the label
  meta.suiteApplied = meta.suite === DEFAULT_SUITE || suiteSupport.any;

  const env = { ...process.env, QA_OUT_DIR: dir, QA_SLUG: meta.slug || '', QA_DEDUPE: meta.dedupe ? '1' : '0', QA_SUITE: meta.suite };
  delete env.DASHBOARD_PASSWORD;

  meta.status = 'running';
  meta.startedAt = new Date().toISOString();
  saveMeta(meta);

  const log = fs.openSync(path.join(dir, 'run.log'), 'a');
  // cwd is what isolates the run: the runner currently ignores --out-dir / QA_* and
  // writes to ./<slug>-autoqa/ relative to its working directory.
  // detached puts it in its own process group, so stop can signal the whole group.
  const child = spawn(process.execPath, args, { cwd: dir, env, detached: true, stdio: ['ignore', log, log] });
  fs.closeSync(log);
  children.set(meta.id, child);
  child.on('error', (e) => finishRun(meta, child, null, null, e));
  child.on('exit', (code, signal) => finishRun(meta, child, code, signal, null));
  watchForStall(meta, child);
  meta.pid = child.pid ?? null;
  saveMeta(meta);
}

// Counts silent checks instead of comparing clock times, so the PC sleeping does not
// look like a hung run on wake-up.
function watchForStall(meta, child) {
  let lastSize = -1, silentMs = 0;
  child.stallTimer = setInterval(() => {
    let size = lastSize;
    try { size = fs.statSync(path.join(runDir(meta.id), 'run.log')).size; } catch { /* counts as silence */ }
    silentMs = size === lastSize ? silentMs + STALL_CHECK_MS : 0;
    lastSize = size;
    if (silentMs >= STALL_MS) killRun(child, 'stalled');
  }, STALL_CHECK_MS);
}

function failureReason(id, code, signal) {
  const how = `Runner exited with ${signal ? `signal ${signal}` : `code ${code}`}`;
  const lines = logTail(id).split('\n');
  const cause = lines.findLast((l) => /^✗ /.test(l)) || lines.findLast((l) => /^\w*Error\b.*: /.test(l));
  return cause ? `${how}: ${cause.replace(/^✗ /, '').slice(0, 300)}` : `${how} without finishing its report`;
}

// Whatever goes wrong in here, the slot is freed and the queue moves on.
function finishRun(meta, child, code, signal, error) {
  if (children.get(meta.id) !== child) return; // 'error' and 'exit' can both fire
  clearTimeout(child.killTimer);
  clearInterval(child.stallTimer);
  children.delete(meta.id);
  Object.assign(meta, { exitCode: code, signal, finishedAt: new Date().toISOString() });
  try {
    meta.progress = parseProgress(logTail(meta.id));
    // Runner exit codes: 0 = clean, 1 = leaks/gaps confirmed, 2 = fatal. A Node crash
    // also exits 1, so 1 only counts as a finished audit if the report was written.
    if (child.killReason === 'stalled') {
      meta.status = 'failed';
      meta.error = `Timed out: no log output for ${STALL_MS / 60_000} minutes`;
    } else if (child.killReason) {
      meta.status = child.killReason;
    } else if (!error && (code === 0 || code === 1) && findFile(meta.id, 'report')) {
      meta.status = 'completed';
      meta.outcome = code === 0 ? 'pass' : 'issues';
      meta.summary = parseSummary(logTail(meta.id));
    } else {
      meta.status = 'failed';
      meta.error = error ? error.message : failureReason(meta.id, code, signal);
    }
    if (meta.status !== 'completed') appendLog(meta.id, `${meta.status[0].toUpperCase()}${meta.status.slice(1)}${meta.error ? `: ${meta.error}` : ''}`);
    saveMeta(meta);
  } catch (e) {
    if (meta.status === 'running') Object.assign(meta, { status: 'failed', error: e.message });
    console.error(`✗ ${meta.id}: ${e.message}`);
  }
  pump();
}

// reason: 'stopped' (by a user), 'stalled' or 'interrupted' (server shutting down)
function killRun(child, reason) {
  if (child.killReason) return;
  child.killReason = reason;
  const signalGroup = (sig) => { try { process.kill(-child.pid, sig); } catch { /* already gone */ } };
  signalGroup('SIGTERM');
  child.killTimer = setTimeout(() => signalGroup('SIGKILL'), KILL_GRACE_MS);
}

// ─── run outputs ─────────────────────────────────────────────────────────────
const FILE_TYPES = {
  report: /^realift-qa-report-.*\.md$/,
  jira: /^jira-description-.*\.md$/,
  'csv-footwear': /-realift-sweep-footwear\.csv$/,
  'csv-non-footwear': /-realift-sweep-non-footwear\.csv$/,
  families: /-families\.json$/,
  log: /^run\.log$/,
  meta: /^meta\.json$/,
};

// Looks in the run folder and one level down (<slug>-autoqa/).
function findFile(id, type) {
  const root = runDir(id);
  const dirs = [root];
  for (const e of fs.readdirSync(root, { withFileTypes: true })) if (e.isDirectory()) dirs.push(path.join(root, e.name));
  for (const dir of dirs) {
    const hit = fs.readdirSync(dir, { withFileTypes: true }).find((e) => e.isFile() && FILE_TYPES[type].test(e.name));
    if (hit) return path.join(dir, hit.name);
  }
  return null;
}

const readIfFound = (id, type) => {
  const file = findFile(id, type);
  return file ? fs.readFileSync(file, 'utf8') : null;
};

function logTail(id) {
  const fd = fs.openSync(path.join(runDir(id), 'run.log'), 'r');
  try {
    const { size } = fs.fstatSync(fd);
    const length = Math.min(size, LOG_TAIL_BYTES);
    const buf = Buffer.alloc(length);
    fs.readSync(fd, buf, 0, length, size - length);
    return buf.toString('utf8');
  } finally { fs.closeSync(fd); }
}

// The log from byte `from` on, at most one chunk. Ends on a line break unless the run is
// over, so a line (or a multi-byte character) that is still being written is never split.
function logChunk(id, from) {
  const fd = fs.openSync(path.join(runDir(id), 'run.log'), 'r');
  try {
    const { size } = fs.fstatSync(fd);
    const start = Math.min(from, size);
    let buf = Buffer.alloc(Math.min(size - start, LOG_CHUNK_BYTES));
    buf = buf.subarray(0, fs.readSync(fd, buf, 0, buf.length, start));
    const atEnd = start + buf.length >= size;
    if (!atEnd || children.has(id)) {
      const cut = buf.lastIndexOf(10) + 1;
      if (cut || atEnd) buf = buf.subarray(0, cut);
    }
    return { log: buf.toString('utf8'), next: start + buf.length, more: !atEnd };
  } finally { fs.closeSync(fd); }
}

// Reads the runner's closing "DONE —" / "CERTIFIED —" lines.
function parseSummary(log) {
  const done = log.match(/DONE — footwear (\d+)\/(\d+) paint · non-footwear (\d+)\/(\d+) suppressed/);
  const cert = log.match(/CERTIFIED — leaks (\d+) · coverage gaps (\d+).*? · flaky (\d+) · unverified (\d+)/);
  if (!done || !cert) return null;
  return {
    footwear: { pass: +done[1], audited: +done[2] },
    nonFootwear: { pass: +done[3], audited: +done[4] },
    leaks: +cert[1], gaps: +cert[2], flaky: +cert[3], unverified: +cert[4],
  };
}

// Latest position from the runner's per-product lines, e.g.
//   🟢 [  12/80] w1 footwear   some-handle …      (sweep)
//   🔴 CONFIRMED  [3/4] some-handle [nopaint, …]  (re-verify)
function parseProgress(log) {
  const last = [...log.matchAll(/\[\s*(\d+)\/(\d+)\] w\d+ (footwear|non-footwear)\b|(?:CONFIRMED|FLAKY|CLEARED|UNVERIFIED)\s+\[(\d+)\/(\d+)\]/g)].pop();
  if (!last) return null;
  const eta = [...log.matchAll(/⏱ .*? ETA (\S+)/g)].pop();
  return {
    phase: last[3] || 're-verify',
    done: +(last[1] ?? last[4]),
    total: +(last[2] ?? last[5]),
    eta: eta ? eta[1] : null,
  };
}

function parseCsv(text) {
  const rows = [];
  let row = [], cell = '', quoted = false;
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (quoted) {
      if (c !== '"') cell += c;
      else if (text[i + 1] === '"') { cell += '"'; i++; } else quoted = false;
    } else if (c === '"') quoted = true;
    else if (c === ',') { row.push(cell); cell = ''; }
    else if (c === '\n') { row.push(cell); rows.push(row); row = []; cell = ''; }
    else if (c !== '\r') cell += c;
  }
  return rows; // an unterminated last line is still being written, so it is dropped
}

// Every product that did not pass. The CSV is append-only while a run is active and the
// latest row per handle wins (same rule as the runner). A FAIL re-verified as CLEARED passed.
function readFindings(meta) {
  const active = children.has(meta.id);
  const findings = [];
  for (const type of ['csv-footwear', 'csv-non-footwear']) {
    const [cols, ...rows] = parseCsv(readIfFound(meta.id, type) || '');
    if (!cols) continue;
    const latest = new Map();
    for (const row of rows) {
      if (row.length !== cols.length) continue;
      const o = Object.fromEntries(cols.map((k, i) => [k, row[i]]));
      latest.set(o.handle, o);
    }
    for (const o of latest.values()) {
      if (!['FAIL', 'ERROR'].includes(o.status) || o.certified === 'CLEARED') continue;
      const kind = o.status === 'ERROR' ? 'error' : type === 'csv-footwear' ? 'gap' : 'leak';
      findings.push({
        kind, handle: o.handle, productType: o.product_type, reason: o.reason, url: o.url,
        certified: kind === 'error' ? null : o.certified || (active ? 'PENDING' : 'UNVERIFIED'),
      });
    }
  }
  return findings;
}

const publicRun = (meta) => {
  const position = queue.indexOf(meta.id);
  return {
    ...meta,
    suite: meta.suite || DEFAULT_SUITE, // runs created before suites existed
    queuePosition: position < 0 ? null : position + 1,
    stopping: !!children.get(meta.id)?.killReason,
    progress: (children.has(meta.id) ? parseProgress(logTail(meta.id)) : meta.progress) || null,
  };
};

// ─── http ────────────────────────────────────────────────────────────────────
const sha256 = (s) => crypto.createHash('sha256').update(String(s)).digest();
const PASSWORD_HASH = sha256(PASSWORD);
const passwordOk = (given) =>
  typeof given === 'string' && crypto.timingSafeEqual(sha256(given), PASSWORD_HASH);

function requireAuth(req, res, next) {
  if (passwordOk(req.get('x-dashboard-password') ?? req.query.password)) return next();
  res.status(401).json({ error: 'Invalid or missing password' });
}

const app = express();
app.disable('x-powered-by');
app.use((req, res, next) => { res.set('Referrer-Policy', 'no-referrer'); next(); }); // ?password= must not leak via Referer
app.use(express.static(path.join(__dirname, 'public')));

app.use('/api', requireAuth, express.json({ limit: '32kb' }));

app.post('/api/auth', (req, res) => res.json({ ok: true }));

app.post('/api/runs', (req, res) => {
  const input = parseRunRequest(req.body);
  if (input.error) return res.status(400).json({ error: input.error });
  if (!fs.existsSync(RUNNER_PATH)) return res.status(500).json({ error: `Runner not found at ${RUNNER_PATH}` });
  if (input.suite !== DEFAULT_SUITE && !runnerSuiteSupport().any) {
    return res.status(400).json({ error: `The QA runner has no ${input.suite} checks yet. Only ${DEFAULT_SUITE} is available.` });
  }
  res.status(201).json(publicRun(createRun(input)));
});

app.get('/api/runs', (req, res) => {
  res.json({
    maxConcurrency: MAX_CONCURRENCY,
    running: children.size,
    queued: queue.length,
    suiteSupported: runnerSuiteSupport().any,
    runs: [...runs.values()].sort((a, b) => b.createdAt.localeCompare(a.createdAt)).map(publicRun),
  });
});

app.param('id', (req, res, next, id) => {
  req.run = runs.get(id); // only known ids get through, so an id can never be a path
  if (!req.run) return res.status(404).json({ error: 'Run not found' });
  next();
});

app.get('/api/runs/:id', (req, res) => {
  res.json({ ...publicRun(req.run), log: logTail(req.run.id) });
});

app.get('/api/runs/:id/log', (req, res) => {
  res.json(logChunk(req.run.id, Math.max(0, parseInt(req.query.from, 10) || 0)));
});

app.post('/api/runs/:id/stop', (req, res) => {
  const meta = req.run;
  const child = children.get(meta.id);
  if (child) {
    killRun(child, 'stopped');
    return res.status(202).json(publicRun(meta));
  }
  const i = queue.indexOf(meta.id);
  if (i < 0) return res.status(409).json({ error: `Run is already ${meta.status}` });
  queue.splice(i, 1);
  meta.status = 'stopped';
  meta.finishedAt = new Date().toISOString();
  saveMeta(meta);
  res.json(publicRun(meta));
});

app.get('/api/runs/:id/results', (req, res) => {
  const { id, status, outcome } = req.run;
  res.json({
    id, status, outcome,
    summary: parseSummary(logTail(id)),
    findings: readFindings(req.run),
    report: readIfFound(id, 'report'),
    jira: readIfFound(id, 'jira'),
    downloads: Object.keys(FILE_TYPES).filter((type) => findFile(id, type)),
  });
});

app.get('/api/runs/:id/download/:type', (req, res, next) => {
  const { type } = req.params;
  if (!Object.hasOwn(FILE_TYPES, type)) {
    return res.status(400).json({ error: `type must be one of: ${Object.keys(FILE_TYPES).join(', ')}` });
  }
  const file = findFile(req.run.id, type);
  if (!file) return res.status(404).json({ error: `No ${type} file for this run` });
  const name = type === 'log' || type === 'meta' ? `${req.run.id}-${path.basename(file)}` : path.basename(file);
  res.download(file, name, { dotfiles: 'allow' }, (e) => { if (e && !res.headersSent) next(e); });
});

app.use('/api', (req, res) => res.status(404).json({ error: 'Not found' }));

app.use((err, req, res, next) => {
  if (res.headersSent) return next(err);
  const status = err.status || 500;
  if (status >= 500) console.error(err);
  res.status(status).json({ error: status >= 500 ? 'Internal server error' : err.message });
});

// ─── start / shutdown ────────────────────────────────────────────────────────
const server = app.listen(PORT, HOST, () => {
  // Only once the port is ours: a second server started by mistake must not touch live runs.
  loadRuns();
  console.log(`QA dashboard  → http://${HOST}:${PORT}`);
  console.log(`Runner        → ${RUNNER_PATH}${fs.existsSync(RUNNER_PATH) ? '' : '   ⚠ NOT FOUND'}`);
  console.log(`Concurrency   → ${MAX_CONCURRENCY} (hard cap ${HARD_MAX_CONCURRENCY})`);
  if (['change-me', 'changeme123'].includes(PASSWORD)) console.warn('⚠ DASHBOARD_PASSWORD is still the default. Change it in .env.');
});

server.on('error', (e) => {
  console.error(e.code === 'EADDRINUSE' ? `✗ Port ${PORT} is already in use. Is the dashboard already running?` : `✗ ${e.message}`);
  process.exit(1);
});

function shutdown() {
  if (shuttingDown) return;
  shuttingDown = true;
  server.close();
  for (const child of children.values()) killRun(child, 'interrupted');
  const timer = setInterval(() => { if (!children.size) { clearInterval(timer); process.exit(0); } }, 100);
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
