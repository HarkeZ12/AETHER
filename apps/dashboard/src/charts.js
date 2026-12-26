export function shortId(value, maxLen = 12) {
  const s = String(value ?? '');
  if (s.length <= maxLen) return s;
  const head = Math.max(4, Math.floor((maxLen - 1) / 2));
  const tail = Math.max(3, maxLen - 1 - head);
  return `${s.slice(0, head)}…${s.slice(-tail)}`;
}

function escapeHtml(value) {
  return String(value ?? '').replace(/[&<>"']/g, (ch) => ({
    '&': '&amp;',
    '<': '&lt;',
    '>': '&gt;',
    '"': '&quot;',
    "'": '&#39;',
  }[ch]));
}

/**
 * Renders an inline SVG multi-line chart of p50 / p95 / p99 client latency (ms).
 */
export function renderLatencyChart(samples) {
  const valid = (samples || []).filter((s) => s.p50Ms !== null && s.p50Ms !== undefined);
  if (valid.length === 0) {
    return '<div class="chart-empty">No latency measurements recorded yet.</div>';
  }

  const width = 560;
  const height = 160;
  const padL = 62;
  const padR = 12;
  const padT = 12;
  const padB = 24;
  const plotW = width - padL - padR;
  const plotH = height - padT - padB;

  const maxMs = Math.max(
    10,
    ...valid.map((s) => Math.max(s.p50Ms || 0, s.p95Ms || 0, s.p99Ms || 0)),
  );

  const xFor = (i) => (valid.length === 1 ? padL + plotW / 2 : padL + (i / (valid.length - 1)) * plotW);
  const yFor = (ms) => padT + plotH - ((ms || 0) / maxMs) * plotH;

  const lineFor = (field, color, dash = '') => {
    const pts = valid.map((s, i) => `${xFor(i).toFixed(1)},${yFor(s[field]).toFixed(1)}`).join(' ');
    if (valid.length === 1) {
      const x = xFor(0).toFixed(1);
      const y = yFor(valid[0][field]).toFixed(1);
      return `<circle cx="${x}" cy="${y}" r="3.5" fill="${color}" />`;
    }
    return `<polyline fill="none" stroke="${color}" stroke-width="2" ${dash ? `stroke-dasharray="${dash}"` : ''} points="${pts}" />`;
  };

  const xLabels = valid.map((s, i) => {
    if (i === 0 || i === valid.length - 1 || i % Math.max(1, Math.ceil(valid.length / 6)) === 0) {
      return `<text x="${xFor(i).toFixed(1)}" y="${height - 6}" text-anchor="middle" class="svg-axis">#${s.seq}</text>`;
    }
    return '';
  }).join('');

  return `
    <svg viewBox="0 0 ${width} ${height}" class="chart-svg" role="img" aria-label="Client latency percentiles in milliseconds">
      <line x1="${padL}" y1="${padT}" x2="${padL}" y2="${padT + plotH}" class="svg-grid" />
      <line x1="${padL}" y1="${padT + plotH}" x2="${width - padR}" y2="${padT + plotH}" class="svg-grid" />
      <text x="${padL - 6}" y="${padT + 8}" text-anchor="end" class="svg-axis">${Math.round(maxMs)} ms</text>
      <text x="${padL - 6}" y="${padT + plotH}" text-anchor="end" class="svg-axis">0</text>
      ${lineFor('p99Ms', '#ff8994', '4,3')}
      ${lineFor('p95Ms', '#ffca83')}
      ${lineFor('p50Ms', '#94b5ff')}
      ${xLabels}
    </svg>`;
}

/**
 * Renders a compact per-replica distribution summary across all samples in the run.
 */
export function renderReplicaBreakdown(samples) {
  if (!samples || samples.length === 0) {
    return '<div class="empty-inline">No replica traffic yet.</div>';
  }
  const totals = new Map();
  let grandTotal = 0;
  for (const s of samples) {
    if (!s.byReplica) continue;
    for (const [replica, count] of Object.entries(s.byReplica)) {
      totals.set(replica, (totals.get(replica) || 0) + count);
      grandTotal += count;
    }
  }
  if (grandTotal === 0) {
    return '<div class="empty-inline">No replica traffic yet.</div>';
  }

  return Array.from(totals.entries())
    .sort((a, b) => a[0].localeCompare(b[0]))
    .map(([replica, count]) => {
      const pct = Math.round((count / grandTotal) * 100);
      const isUnknown = replica === 'unknown';
      return `
        <div class="replica-bar-row">
          <span class="mono strong id-trunc" title="${escapeHtml(replica)}">${escapeHtml(shortId(replica))}</span>
          <div class="bar-track"><div class="bar-fill ${isUnknown ? 'bar-danger' : ''}" style="width:${pct}%"></div></div>
          <span class="mono muted">${count} (${pct}%)</span>
        </div>`;
    }).join('');
}
