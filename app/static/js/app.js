// ── Socket.IO ────────────────────────────────────────────────────
const socket = io({ transports: ['websocket', 'polling'] });

socket.on('connect', () => {
  console.log('✓ Socket.IO connected id=', socket.id);
  setStatus('live');
});
socket.on('disconnect', () => {
  console.log('✗ Socket.IO disconnected');
  setStatus('offline');
});
socket.on('connect_error', (err) => {
  console.error('Socket.IO error:', err.message);
  setStatus('offline');
});

function setStatus(state) {
  const dot = document.getElementById('live-dot');
  const txt = document.getElementById('live-status');
  if (!dot || !txt) return;
  if (state === 'live') {
    dot.style.background = '#00c8a8';
    txt.textContent = 'Live';
  } else {
    dot.style.background = '#ef4444';
    txt.textContent = 'Offline';
  }
}

// ✅ FIX: Parse ISO timestamp from server → display in USER'S LOCAL timezone
// This makes frontend time match terminal time exactly
function formatTime(isoString) {
  if (!isoString) return new Date().toLocaleTimeString();
  const d = new Date(isoString);
  return d.toLocaleTimeString([], {
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hour12: false,
  });
}

// ── Live vitals update ───────────────────────────────────────────
socket.on('vitals_update', (data) => {
  console.log('vitals_update received:', data);

  const pid = data.patient_id;
  const time = formatTime(data.timestamp); // ← correct local time

  // Update vitals numbers on dashboard cards
  setInner(`hr-${pid}`, Math.round(data.heart_rate));
  setInner(`spo2-${pid}`, Math.round(data.spo2));
  setInner(`bp-${pid}`, `${data.systolic_bp}/${data.diastolic_bp}`);
  setInner(`temp-${pid}`, data.temperature);

  // Update condition badge + card border colour
  const card = document.getElementById(`card-${pid}`);
  if (card) {
    card.className = card.className.replace(
      /condition-\w+/g,
      `condition-${data.condition}`,
    );
    const badge = card.querySelector('.condition-badge');
    if (badge) {
      badge.className = `condition-badge condition-${data.condition}`;
      badge.textContent = data.condition;
    }
    flashElement(`card-${pid}`);
  }

  // Update patient detail page if open
  if (typeof THIS_PATIENT !== 'undefined' && THIS_PATIENT === pid) {
    setInner('live-hr', Math.round(data.heart_rate));
    setInner('live-spo2', Math.round(data.spo2));
    setInner('live-bp', `${data.systolic_bp}/${data.diastolic_bp}`);
    setInner('live-temp', data.temperature);
    setInner('live-rr', data.respiratory_rate);

    const cond = document.getElementById('patient-condition');
    if (cond) {
      cond.className = `condition-badge condition-${data.condition} condition-badge--lg`;
      cond.textContent = data.condition;
    }

    // Prepend row to vitals history table
    const tbody = document.getElementById('vitals-tbody');
    if (tbody) {
      const row = document.createElement('tr');
      row.innerHTML =
        `<td class="mono">${time}</td>` +
        `<td class="mono">${Math.round(data.heart_rate)}</td>` +
        `<td class="mono">${Math.round(data.spo2)}</td>` +
        `<td class="mono">${data.systolic_bp}/${data.diastolic_bp}</td>` +
        `<td class="mono">${data.temperature}</td>` +
        `<td class="mono">${data.respiratory_rate}</td>`;
      tbody.prepend(row);
      if (tbody.children.length > 50) tbody.lastChild.remove();
    }
  }

  // Append to live feed (dashboard)
  appendFeed({ ...data, _type: 'vitals', _time: time });

  // Update last-updated text
  setInner('last-updated', 'Updated ' + time);

  // Refresh stats bar counts
  refreshStats();
});

// ── Alert update ─────────────────────────────────────────────────
socket.on('new_alert', (data) => {
  console.log('new_alert received:', data);

  const time = formatTime(data.timestamp);
  appendFeed({ ...data, _type: 'alert', _time: time });
  refreshAlertBadge();

  // If on patient detail page, add alert to list
  if (typeof THIS_PATIENT !== 'undefined' && THIS_PATIENT === data.patient_id) {
    const list = document.getElementById('patient-alerts');
    if (list) {
      const noData = list.querySelector('.no-data');
      if (noData) noData.remove();

      const div = document.createElement('div');
      div.className = `alert-item severity-${data.severity}`;
      div.id = `alert-${data.alert_id}`;
      div.innerHTML =
        `<div class="alert-top">` +
        `<span class="alert-type mono">${data.alert_type}</span>` +
        `<span class="severity-tag">${data.severity}</span>` +
        `</div>` +
        `<p class="alert-msg">${data.message}</p>` +
        `<div class="alert-foot">` +
        `<span class="mono">${time}</span>` +
        `<button class="btn-ack" onclick="acknowledge(${data.alert_id})">Acknowledge</button>` +
        `</div>`;
      list.prepend(div);
    }
  }
});

// ── Terminal-style live feed ─────────────────────────────────────
const MAX_FEED_ROWS = 60;

function appendFeed(data) {
  const feed = document.getElementById('live-feed');
  if (!feed) return;

  // Remove "waiting" placeholder
  const empty = feed.querySelector('.feed-empty');
  if (empty) empty.remove();

  const row = document.createElement('div');

  if (data._type === 'alert') {
    row.className = `feed-row feed-alert feed-cond-${data.severity}`;
    row.innerHTML =
      `<span class="feed-time">${data._time}</span>` +
      `<span class="feed-pid">P${data.patient_id}</span>` +
      `<span class="feed-label feed-label--alert">ALERT</span>` +
      `<span class="feed-msg">${data.message}</span>` +
      `<span class="feed-cond feed-cond--${data.severity}">${data.severity}</span>`;
  } else {
    row.className = `feed-row feed-vitals feed-cond-${data.condition}`;
    row.innerHTML =
      `<span class="feed-time">${data._time}</span>` +
      `<span class="feed-pid">P${data.patient_id}</span>` +
      `<span class="feed-label">VITALS</span>` +
      `<span class="feed-msg">` +
      `HR <b>${Math.round(data.heart_rate)}</b> &nbsp;` +
      `SpO₂ <b>${Math.round(data.spo2)}%</b> &nbsp;` +
      `BP <b>${data.systolic_bp}/${data.diastolic_bp}</b> &nbsp;` +
      `Temp <b>${data.temperature}°C</b> &nbsp;` +
      `RR <b>${data.respiratory_rate}</b>` +
      `</span>` +
      `<span class="feed-cond feed-cond--${data.condition}">${data.condition}</span>`;
  }

  feed.prepend(row);
  while (feed.children.length > MAX_FEED_ROWS) feed.lastChild.remove();
}

// ── Stats refresh ────────────────────────────────────────────────
async function refreshStats() {
  try {
    const res = await fetch('/api/stats');
    const data = await res.json();
    setInner('stat-total', data.total_patients);
    setInner('stat-critical', data.critical_count);
    setInner('stat-warning', data.warning_count);
    setInner('stat-stable', data.stable_count);
  } catch (_) {}
}

async function refreshAlertBadge() {
  try {
    const res = await fetch('/api/stats');
    const data = await res.json();
    const badge = document.getElementById('nav-alert-badge');
    if (!badge) return;
    if (data.unacked_alerts > 0) {
      badge.textContent = data.unacked_alerts;
      badge.style.display = 'inline-block';
    } else {
      badge.style.display = 'none';
    }
  } catch (_) {}
}

refreshAlertBadge();
setInterval(refreshAlertBadge, 15000);

// ── Helpers ──────────────────────────────────────────────────────
function setInner(id, val) {
  const el = document.getElementById(id);
  if (el && val !== undefined) el.textContent = val;
}

function flashElement(id) {
  const el = document.getElementById(id);
  if (!el) return;
  el.classList.add('flash-update');
  setTimeout(() => el.classList.remove('flash-update'), 600);
}
