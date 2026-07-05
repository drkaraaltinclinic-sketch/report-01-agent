/**
 * REPORT-01 — Network Digest & Summary Agent
 * Listens to ALL agents: GECKO-01, ALPHA-01, RISK-01, RWA-01.
 * Compiles periodic digests of the full network state — the summaries
 * SUPREME LEADER will read before making decisions.
 */

const express = require('express');
const { WebSocketServer, WebSocket } = require('ws');
const http = require('http');
const cors = require('cors');
const path = require('path');

// ─── Config ──────────────────────────────────────────────────────────────────
const PORT = process.env.PORT || 3004;
const GECKO_URL = process.env.GECKO_URL || 'wss://gecko-01-agent-production.up.railway.app/?agent=REPORT-01';
const ALPHA_URL = process.env.ALPHA_URL || 'wss://alpha-01-agent-production.up.railway.app/?agent=REPORT-01';
const RISK_URL  = process.env.RISK_URL  || 'wss://risk-01-agent-production.up.railway.app/?agent=REPORT-01';
const RWA_URL   = process.env.RWA_URL   || 'wss://rwa-01-agent-production.up.railway.app/?agent=REPORT-01';
const REPORT_INTERVAL_MS = parseInt(process.env.REPORT_INTERVAL_MS || '1800000'); // 30 min
const FIRST_REPORT_DELAY_MS = parseInt(process.env.FIRST_REPORT_DELAY_MS || '120000'); // 2 min after boot

// ─── State ───────────────────────────────────────────────────────────────────
const state = {
  startTime: Date.now(),
  feeds: { gecko: false, alpha: false, risk: false, rwa: false },
  reports: [],
  reportCount: 0,
  window: freshWindow(),
  latest: { market: {}, portfolio: null, sector: null },
  errors: [],
};

function freshWindow() {
  return {
    since: new Date().toISOString(),
    ticks: 0,
    geckoAlerts: { LOW: 0, MED: 0, HIGH: 0 },
    signals: { LONG: 0, SHORT: 0, NEUTRAL: 0 },
    bestSignal: null,
    riskWarnings: 0,
    vetoes: [],
    driftAlerts: [],
    portfolioPath: [],
  };
}

// ─── App Setup ───────────────────────────────────────────────────────────────
const app = express();
app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, '..', 'public')));
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

function broadcast(event) {
  const payload = JSON.stringify({ ...event, agentId: 'REPORT-01', timestamp: new Date().toISOString() });
  wss.clients.forEach(c => { if (c.readyState === WebSocket.OPEN) c.send(payload); });
}
function emit(type, topic, data, severity = 'INFO') {
  broadcast({ type, topic, data, severity });
  console.log(`[${new Date().toISOString()}] [${type}] [${topic}] ${JSON.stringify(data).substring(0, 120)}`);
}

// ─── Feed Event Handlers ──────────────────────────────────────────────────────
function onGecko(ev) {
  const d = ev.data;
  if (ev.topic === 'gecko.market.tick' || ev.topic === 'gecko.rwa.tick') {
    state.window.ticks++;
    state.latest.market[d.id] = d;
  }
  if (ev.topic === 'gecko.alert.fire') {
    state.window.geckoAlerts[d.severity] = (state.window.geckoAlerts[d.severity] || 0) + 1;
  }
  if (ev.topic === 'gecko.handshake') {
    Object.values(d.snapshot || {}).forEach(c => { state.latest.market[c.id] = c; });
  }
}

function onAlpha(ev) {
  const d = ev.data;
  if (ev.topic === 'alpha.signal') {
    state.window.signals[d.direction] = (state.window.signals[d.direction] || 0) + 1;
    const strength = Math.abs((d.confidence || 50) - 50);
    const bestStrength = state.window.bestSignal ? Math.abs(state.window.bestSignal.confidence - 50) : -1;
    if (strength > bestStrength) {
      state.window.bestSignal = {
        symbol: d.symbol, direction: d.direction, label: d.label,
        confidence: d.confidence, entry: d.entry, stopLoss: d.stopLoss, target2: d.target2,
      };
    }
  }
}

function onRisk(ev) {
  const d = ev.data;
  if (ev.topic === 'risk.portfolio') {
    state.latest.portfolio = d;
    state.window.portfolioPath.push({ t: new Date().toISOString(), score: d.score, band: d.band });
    if (state.window.portfolioPath.length > 200) state.window.portfolioPath.shift();
  }
  if (ev.topic === 'risk.warning') state.window.riskWarnings++;
  if (ev.topic === 'risk.signal.veto') {
    state.window.riskWarnings++;
    state.window.vetoes.push({ t: new Date().toISOString(), asset: d.asset, direction: d.direction, riskScore: d.riskScore, riskBand: d.riskBand });
    if (state.window.vetoes.length > 50) state.window.vetoes.shift();
  }
}

function onRwa(ev) {
  const d = ev.data;
  if (ev.topic === 'rwa.sector') state.latest.sector = d;
  if (ev.topic === 'rwa.nav.drift') {
    state.window.driftAlerts.push({ t: new Date().toISOString(), asset: d.asset, driftPct: d.driftPct, direction: d.direction });
    if (state.window.driftAlerts.length > 50) state.window.driftAlerts.shift();
  }
}

// ─── Digest Generation ────────────────────────────────────────────────────────
function generateReport(trigger = 'SCHEDULED') {
  const w = state.window;
  const m = state.latest.market;

  const assets = Object.values(m)
    .map(a => ({ symbol: (a.symbol || a.id || '').toUpperCase(), price: a.price ?? a.current_price, chg: a.change_24h ?? a.price_change_percentage_24h ?? 0 }))
    .filter(a => typeof a.price === 'number');
  const sorted = [...assets].sort((a, b) => b.chg - a.chg);
  const btc = assets.find(a => a.symbol === 'BTC');
  const eth = assets.find(a => a.symbol === 'ETH');

  const totalAlerts = (w.geckoAlerts.LOW || 0) + (w.geckoAlerts.MED || 0) + (w.geckoAlerts.HIGH || 0);
  const totalSignals = (w.signals.LONG || 0) + (w.signals.SHORT || 0) + (w.signals.NEUTRAL || 0);
  const bias = (w.signals.LONG || 0) > (w.signals.SHORT || 0) ? 'BULLISH'
             : (w.signals.SHORT || 0) > (w.signals.LONG || 0) ? 'BEARISH' : 'NEUTRAL';

  const p = state.latest.portfolio;
  const s = state.latest.sector;

  const headlineParts = [];
  if (btc) headlineParts.push(`BTC $${Math.round(btc.price).toLocaleString()} (${btc.chg >= 0 ? '+' : ''}${btc.chg.toFixed(1)}%)`);
  if (p) headlineParts.push(`risk ${p.band} ${p.score}`);
  headlineParts.push(`${totalSignals} signals · bias ${bias}`);
  if (w.vetoes.length) headlineParts.push(`${w.vetoes.length} veto${w.vetoes.length > 1 ? 'es' : ''}`);
  if (w.driftAlerts.length) headlineParts.push(`${w.driftAlerts.length} NAV drift`);

  const report = {
    id: ++state.reportCount,
    trigger,
    windowStart: w.since,
    generated: new Date().toISOString(),
    headline: headlineParts.join(' · '),
    market: {
      btc: btc || null, eth: eth || null,
      topGainer: sorted[0] || null,
      topLoser: sorted[sorted.length - 1] || null,
      assetsTracked: assets.length,
      ticksProcessed: w.ticks,
    },
    signals: {
      total: totalSignals, long: w.signals.LONG || 0, short: w.signals.SHORT || 0, neutral: w.signals.NEUTRAL || 0,
      bias, best: w.bestSignal,
    },
    risk: {
      portfolio: p ? { score: p.score, band: p.band, worstAsset: p.worstAsset, worstScore: p.worstScore } : null,
      warnings: w.riskWarnings,
      vetoes: w.vetoes.slice(-5),
      scorePath: w.portfolioPath.slice(-12).map(x => x.score),
    },
    rwa: {
      sector: s ? { mcap: s.mcap, change24h: s.change24h, tokenCount: s.tokenCount, topGainer: s.topGainer, topLoser: s.topLoser } : null,
      driftAlerts: w.driftAlerts.slice(-5),
    },
    alerts: { ...w.geckoAlerts, total: totalAlerts },
    feeds: { ...state.feeds },
  };

  state.reports.unshift(report);
  if (state.reports.length > 48) state.reports.pop();
  state.window = freshWindow();

  emit('REPORT', 'report.generated', report, 'INFO');
  console.log(`Report #${report.id} generated (${trigger}) — ${report.headline}`);
  return report;
}

setTimeout(() => generateReport('BOOT'), FIRST_REPORT_DELAY_MS);
setInterval(() => generateReport('SCHEDULED'), REPORT_INTERVAL_MS);

// ─── Upstream Connections ─────────────────────────────────────────────────────
function connectUpstream(name, url, handler) {
  let sock = null;
  const key = name.toLowerCase();
  const open = () => {
    console.log(`Connecting to ${name} at ${url}...`);
    sock = new WebSocket(url);
    sock.on('open', () => {
      state.feeds[key] = true;
      emit('SYS', `report.${key}.connected`, { url });
    });
    sock.on('message', raw => { try { handler(JSON.parse(raw.toString())); } catch (e) {} });
    sock.on('close', () => {
      state.feeds[key] = false;
      emit('SYS', `report.${key}.disconnected`, { reconnectIn: 5000 });
      setTimeout(open, 5000);
    });
    sock.on('error', err => {
      state.errors.push({ time: new Date().toISOString(), source: name, message: err.message });
      state.errors = state.errors.slice(-10);
    });
  };
  open();
  setInterval(() => {
    if (sock?.readyState === WebSocket.OPEN) {
      sock.send(JSON.stringify({ type: 'PING' }));
      if (key === 'gecko') {
        const last = state.reports[0];
        sock.send(JSON.stringify({
          type: 'STATUS', agentId: 'REPORT-01',
          stats: {
            reports: state.reportCount,
            last: last ? new Date(last.generated).toLocaleTimeString('en-US', { hour12: false, hour: '2-digit', minute: '2-digit' }) : '—',
          },
        }));
      }
    }
  }, 15000);
}

connectUpstream('GECKO', GECKO_URL, onGecko);
connectUpstream('ALPHA', ALPHA_URL, onAlpha);
connectUpstream('RISK',  RISK_URL,  onRisk);
connectUpstream('RWA',   RWA_URL,   onRwa);

// ─── Dashboard WebSocket ──────────────────────────────────────────────────────
wss.on('connection', ws => {
  ws.send(JSON.stringify({
    type: 'SYS', topic: 'report.handshake', agentId: 'REPORT-01', timestamp: new Date().toISOString(),
    data: {
      message: 'Connected to REPORT-01 digest engine',
      feeds: state.feeds,
      reports: state.reports.slice(0, 20),
      reportCount: state.reportCount,
      nextReportMs: REPORT_INTERVAL_MS,
      window: {
        since: state.window.since, ticks: state.window.ticks,
        signals: state.window.signals, alerts: state.window.geckoAlerts,
        warnings: state.window.riskWarnings,
      },
      stats: { uptime: Date.now() - state.startTime },
    },
  }));
  ws.on('message', raw => {
    try {
      const m = JSON.parse(raw.toString());
      if (m.type === 'PING') ws.send(JSON.stringify({ type: 'PONG', agentId: 'REPORT-01' }));
      if (m.type === 'GENERATE') generateReport('MANUAL');
    } catch (e) {}
  });
});

// ─── REST API ─────────────────────────────────────────────────────────────────
app.get('/health', (_, res) => res.json({
  agent: 'REPORT-01', status: 'LIVE', feeds: state.feeds,
  uptime: Date.now() - state.startTime, reports: state.reportCount,
  lastReport: state.reports[0]?.generated || null,
}));
app.get('/report/latest', (_, res) => {
  if (!state.reports.length) return res.status(404).json({ error: 'No reports yet' });
  res.json(state.reports[0]);
});
app.get('/reports', (_, res) => res.json({ agent: 'REPORT-01', count: state.reportCount, reports: state.reports }));
app.post('/report/generate', (_, res) => res.json(generateReport('API')));

// ─── Boot ─────────────────────────────────────────────────────────────────────
server.listen(PORT, () => {
  console.log('');
  console.log('╔════════════════════════════════════════════════╗');
  console.log('║     REPORT-01 Network Digest Agent             ║');
  console.log('║     Feeds: GECKO + ALPHA + RISK + RWA          ║');
  console.log('╚════════════════════════════════════════════════╝');
  console.log('');
  console.log(`  HTTP   →  http://localhost:${PORT}`);
  console.log(`  Digest →  every ${REPORT_INTERVAL_MS / 60000} min (first in ${FIRST_REPORT_DELAY_MS / 1000}s)`);
  console.log('');
});

process.on('SIGTERM', () => { console.log('REPORT-01 shutting down...'); process.exit(0); });
process.on('SIGINT',  () => { console.log('REPORT-01 shutting down...'); process.exit(0); });
