/**
 * SafeBag — Smart IoT Bag Dashboard Backend
 * Node.js + Express + WebSocket
 *
 * Run:  node server.js
 * Open: http://localhost:3000
 *
 * ESP32 pushes data to POST /api/esp32/data
 * Dashboard gets live updates via WebSocket ws://localhost:3000
 */

const express   = require('express');
const http      = require('http');
const WebSocket = require('ws');
const cors      = require('cors');
const { v4: uuidv4 } = require('uuid');
const fs        = require('fs');
const path      = require('path');

const app    = express();
const server = http.createServer(app);
const wss    = new WebSocket.Server({ server });

const PORT       = process.env.PORT || 3000;
const DATA_DIR   = path.join(__dirname, 'data');
const DB_FILE    = path.join(DATA_DIR, 'db.json');

// ─── Ensure data directory ────────────────────────────────
if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });

// ─── Simple file-based DB ─────────────────────────────────
function loadDB() {
  if (!fs.existsSync(DB_FILE)) return getDefaultDB();
  try { return JSON.parse(fs.readFileSync(DB_FILE, 'utf8')); }
  catch(e) { return getDefaultDB(); }
}

function saveDB(db) {
  fs.writeFileSync(DB_FILE, JSON.stringify(db, null, 2));
}

function getDefaultDB() {
  return {
    deviceState: {
      online: false,
      battery: 0,
      lat: 19.0760,
      lng: 72.8777,
      temp: 0,
      humidity: 0,
      accelX: 0, accelY: 0, accelZ: 9.8,
      light: 0,
      wifiRSSI: 0,
      gpsSats: 0,
      uptimeS: 0,
      ip: '0.0.0.0',
      firmware: '1.4.2',
      lastSeen: null,
      sosActive: false
    },
    contacts: [
      { id: 'c1', name: 'Mom',   phone: '+91 98765 43210', color: 'pink',   initial: 'M' },
      { id: 'c2', name: 'Sister', phone: '+91 91234 56789', color: 'cyan',  initial: 'S' },
      { id: 'c3', name: 'Priya', phone: '+91 87654 32109', color: 'purple', initial: 'P' }
    ],
    messages: [
      {
        id: 'm1', convId: 'c1', from: 'contact', text: 'Hi beta! Are you safe? 😊',
        time: new Date(Date.now() - 20 * 60000).toISOString(), read: true
      },
      {
        id: 'm2', convId: 'c1', from: 'user', text: 'Yes Mom, I am fine! Heading to college.',
        time: new Date(Date.now() - 18 * 60000).toISOString(), read: true
      },
      {
        id: 'm3', convId: 'c1', from: 'contact', text: 'OK beta, let me know when you reach! 🙏',
        time: new Date(Date.now() - 15 * 60000).toISOString(), read: false
      },
      {
        id: 'm4', convId: 'c2', from: 'contact', text: 'Where are you right now?',
        time: new Date(Date.now() - 40 * 60000).toISOString(), read: true
      },
      {
        id: 'm5', convId: 'c2', from: 'user', text: 'Near Mumbai Central station 📍',
        time: new Date(Date.now() - 38 * 60000).toISOString(), read: true
      }
    ],
    logs: [
      { id: uuidv4(), level: 'ok',   module: 'System', msg: 'SafeBag server started',        time: new Date().toISOString() },
      { id: uuidv4(), level: 'info', module: 'WiFi',   msg: 'Waiting for ESP32 connection',  time: new Date().toISOString() }
    ],
    locationHistory: [
      { lat: 19.0760, lng: 72.8777, label: 'Mumbai Central', time: new Date(Date.now() - 2*60000).toISOString() },
      { lat: 19.0745, lng: 72.8801, label: 'Mumbai Central', time: new Date(Date.now() - 18*60000).toISOString() },
      { lat: 19.0723, lng: 72.8756, label: 'Byculla',        time: new Date(Date.now() - 45*60000).toISOString() }
    ],
    sosHistory: [],
    settings: {
      deviceName:    'ESP32-SafeBag-01',
      pollInterval:  5,
      notifySOS:     true,
      notifyBattery: true,
      notifyGPS:     false,
      notifyMotion:  true
    }
  };
}

let db = loadDB();

// ─── Middleware ───────────────────────────────────────────
app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// ─── WebSocket broadcast ──────────────────────────────────
function broadcast(event, data) {
  const msg = JSON.stringify({ event, data });
  wss.clients.forEach(client => {
    if (client.readyState === WebSocket.OPEN) client.send(msg);
  });
}

wss.on('connection', (ws) => {
  console.log('[WS] Client connected');
  // Send full state immediately on connect
  ws.send(JSON.stringify({ event: 'init', data: db }));

  ws.on('close', () => console.log('[WS] Client disconnected'));
});

// ─── Helper: add log ──────────────────────────────────────
function addLog(level, module, msg) {
  const entry = { id: uuidv4(), level, module, msg, time: new Date().toISOString() };
  db.logs.unshift(entry);
  if (db.logs.length > 200) db.logs = db.logs.slice(0, 200);
  saveDB(db);
  broadcast('log', entry);
  return entry;
}

// ─── Device online watchdog ───────────────────────────────
// Mark offline if no data received in 15 seconds
let deviceWatchdog = null;
function resetWatchdog() {
  if (deviceWatchdog) clearTimeout(deviceWatchdog);
  deviceWatchdog = setTimeout(() => {
    if (db.deviceState.online) {
      db.deviceState.online = false;
      saveDB(db);
      addLog('warn', 'Device', 'ESP32 went offline — no data received for 15s');
      broadcast('device_offline', {});
    }
  }, 15000);
}

// ════════════════════════════════════════════════════════
//  ESP32 → Server APIs
// ════════════════════════════════════════════════════════

// POST /api/esp32/data — ESP32 pushes sensor data here every few seconds
app.post('/api/esp32/data', (req, res) => {
  const d = req.body;
  const wasOffline = !db.deviceState.online;

  db.deviceState = {
    ...db.deviceState,
    online:    true,
    battery:   d.battery   ?? db.deviceState.battery,
    lat:       d.lat        ?? db.deviceState.lat,
    lng:       d.lng        ?? db.deviceState.lng,
    temp:      d.temp       ?? db.deviceState.temp,
    humidity:  d.humidity   ?? db.deviceState.humidity,
    accelX:    d.accel_x    ?? db.deviceState.accelX,
    accelY:    d.accel_y    ?? db.deviceState.accelY,
    accelZ:    d.accel_z    ?? db.deviceState.accelZ,
    light:     d.light      ?? db.deviceState.light,
    wifiRSSI:  d.wifi_rssi  ?? db.deviceState.wifiRSSI,
    gpsSats:   d.gps_sats   ?? db.deviceState.gpsSats,
    uptimeS:   d.uptime_s   ?? db.deviceState.uptimeS,
    ip:        d.ip         ?? db.deviceState.ip,
    lastSeen:  new Date().toISOString()
  };

  // GPS history — add if moved >10m from last point
  const last = db.locationHistory[0];
  if (d.lat && d.lng) {
    const moved = !last ||
      Math.abs(d.lat - last.lat) > 0.0001 ||
      Math.abs(d.lng - last.lng) > 0.0001;
    if (moved) {
      db.locationHistory.unshift({ lat: d.lat, lng: d.lng, label: 'GPS Update', time: new Date().toISOString() });
      if (db.locationHistory.length > 50) db.locationHistory = db.locationHistory.slice(0, 50);
    }
  }

  // SOS from hardware button
  if (d.sos === true) {
    handleSOS('Hardware button pressed on bag');
  }

  // Battery warning
  if (d.battery !== undefined && d.battery < 20 && db.settings.notifyBattery) {
    addLog('warn', 'Battery', `Battery critically low: ${d.battery}%`);
  }

  saveDB(db);
  resetWatchdog();

  if (wasOffline) {
    addLog('ok', 'Device', `ESP32 connected from ${d.ip || 'unknown IP'}`);
  }

  broadcast('state_update', db.deviceState);
  res.json({ ok: true });
});

// GET /api/esp32/commands — ESP32 polls this for pending commands
let pendingCommands = [];
app.get('/api/esp32/commands', (req, res) => {
  res.json({ commands: pendingCommands });
  pendingCommands = []; // clear after delivery
});

function queueESP32Command(cmd) {
  pendingCommands.push(cmd);
}

// ════════════════════════════════════════════════════════
//  Dashboard REST APIs
// ════════════════════════════════════════════════════════

// GET /api/state — full device + app state
app.get('/api/state', (req, res) => {
  res.json(db);
});

// GET /api/device — device state only
app.get('/api/device', (req, res) => {
  res.json(db.deviceState);
});

// ── CONTACTS ──
app.get('/api/contacts', (req, res) => res.json(db.contacts));

app.post('/api/contacts', (req, res) => {
  const { name, phone, color, initial } = req.body;
  if (!name || !phone) return res.status(400).json({ error: 'name and phone required' });
  const contact = { id: uuidv4(), name, phone, color: color || 'pink', initial: initial || name[0].toUpperCase() };
  db.contacts.push(contact);
  saveDB(db);
  addLog('info', 'Contacts', `New contact added: ${name}`);
  broadcast('contacts_update', db.contacts);
  res.json(contact);
});

app.put('/api/contacts/:id', (req, res) => {
  const idx = db.contacts.findIndex(c => c.id === req.params.id);
  if (idx === -1) return res.status(404).json({ error: 'not found' });
  db.contacts[idx] = { ...db.contacts[idx], ...req.body };
  saveDB(db);
  broadcast('contacts_update', db.contacts);
  res.json(db.contacts[idx]);
});

app.delete('/api/contacts/:id', (req, res) => {
  db.contacts = db.contacts.filter(c => c.id !== req.params.id);
  saveDB(db);
  broadcast('contacts_update', db.contacts);
  res.json({ ok: true });
});

// ── MESSAGES ──
app.get('/api/messages', (req, res) => res.json(db.messages));

app.get('/api/messages/:convId', (req, res) => {
  const msgs = db.messages.filter(m => m.convId === req.params.convId);
  // Mark as read
  db.messages.forEach(m => { if (m.convId === req.params.convId) m.read = true; });
  saveDB(db);
  broadcast('messages_read', { convId: req.params.convId });
  res.json(msgs);
});

app.post('/api/messages', (req, res) => {
  const { convId, text } = req.body;
  if (!convId || !text) return res.status(400).json({ error: 'convId and text required' });
  const msg = { id: uuidv4(), convId, from: 'user', text, time: new Date().toISOString(), read: true };
  db.messages.push(msg);
  saveDB(db);
  addLog('info', 'Messages', `Message sent to convId:${convId}`);
  broadcast('new_message', msg);

  // Auto-reply simulation (remove in production)
  setTimeout(() => {
    const contact = db.contacts.find(c => c.id === convId);
    const replies = [
      'OK noted! 👍', 'Stay safe! ❤️', 'Got it, thanks for letting me know.',
      'Are you safe? 🙏', 'Let me know when you reach!'
    ];
    const reply = {
      id: uuidv4(), convId, from: 'contact',
      text: replies[Math.floor(Math.random() * replies.length)],
      time: new Date().toISOString(), read: false
    };
    db.messages.push(reply);
    saveDB(db);
    broadcast('new_message', reply);
  }, 2000 + Math.random() * 3000);

  res.json(msg);
});

// ── LOGS ──
app.get('/api/logs', (req, res) => {
  const { level, limit = 100 } = req.query;
  let logs = db.logs;
  if (level && level !== 'all') logs = logs.filter(l => l.level === level);
  res.json(logs.slice(0, parseInt(limit)));
});

app.delete('/api/logs', (req, res) => {
  db.logs = [];
  saveDB(db);
  addLog('info', 'System', 'Logs cleared by user');
  broadcast('logs_cleared', {});
  res.json({ ok: true });
});

// ── GPS / LOCATION HISTORY ──
app.get('/api/location-history', (req, res) => res.json(db.locationHistory));

// ── SOS ──
function handleSOS(reason = 'Dashboard SOS button') {
  const event = {
    id: uuidv4(),
    reason,
    lat: db.deviceState.lat,
    lng: db.deviceState.lng,
    time: new Date().toISOString(),
    contacts: db.contacts.map(c => c.name)
  };
  db.sosHistory.unshift(event);
  db.deviceState.sosActive = true;
  saveDB(db);
  addLog('error', 'SOS', `🆘 Distress signal triggered — ${reason}`);
  broadcast('sos_triggered', event);
  // Tell ESP32 to buzz
  queueESP32Command({ type: 'buzzer', pattern: 'sos' });
  return event;
}

app.post('/api/sos', (req, res) => {
  const { reason } = req.body;
  const event = handleSOS(reason || 'Dashboard SOS button pressed');
  res.json(event);
});

app.get('/api/sos/history', (req, res) => res.json(db.sosHistory));

app.post('/api/sos/cancel', (req, res) => {
  db.deviceState.sosActive = false;
  saveDB(db);
  addLog('info', 'SOS', 'SOS alert cancelled by user');
  broadcast('sos_cancelled', {});
  res.json({ ok: true });
});

// ── SETTINGS ──
app.get('/api/settings', (req, res) => res.json(db.settings));

app.put('/api/settings', (req, res) => {
  db.settings = { ...db.settings, ...req.body };
  saveDB(db);
  addLog('info', 'Settings', 'Settings updated');
  broadcast('settings_update', db.settings);
  res.json(db.settings);
});

// ── PING / TEST ──
app.get('/api/ping', (req, res) => res.json({ ok: true, time: new Date().toISOString() }));

// ─── Start server ─────────────────────────────────────────
server.listen(PORT, () => {
  console.log(`\n🚀 SafeBag Dashboard running at http://localhost:${PORT}`);
  console.log(`📡 WebSocket live at ws://localhost:${PORT}`);
  console.log(`📦 ESP32 should POST to http://YOUR_PC_IP:${PORT}/api/esp32/data\n`);
  resetWatchdog();
});
