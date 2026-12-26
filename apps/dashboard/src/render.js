import { getSortedSamples, getSortedTimeline } from './state.js';
import { renderLatencyChart, renderReplicaBreakdown, shortId } from './charts.js';
import { isExperimentInProgress } from './experiments.js';
import { describe, isTrafficRunning, recentSeconds, serverName, serverView } from './story.js';

const POWER_TEXT = { off: 'No power', starting: 'Starting up', lost: 'No contact' };
const APP_TEXT = { running: 'App running', starting: 'The app is starting', none: 'On standby' };

const EVENT_TEXT = {
  'worker.ready': (t) => `${serverName(t)} is up`,
  'worker.stale': (t) => `${serverName(t)} stopped answering`,
  'worker.degraded': (t) => `${serverName(t)} is quarantined`,
  'route.added': (t) => `Traffic goes to copy ${shortId(t)}`,
  'route.removed': (t) => `Traffic left copy ${shortId(t)}`,
  'assignment.committed': () => 'The servers agreed on a new plan',
  'raft.leaderChanged': () => 'The leader changed',
  'run.started': () => 'Traffic started',
  'run.finished': () => 'Traffic stopped',
  'experiment.started': (t) => `Failure started on ${t}`,
  'experiment.restoring': () => 'Repair started',
  'experiment.restored': () => 'Repair finished',
  'experiment.failed': () => 'Repair failed',
};

function setText(el, text) {
  if (el.textContent !== text) el.textContent = text;
}

// All three rack layers share the server's current status color.
function rack() {
  const layers = [40, 20, 0].map(y => `
    <g transform="translate(0 ${y})">
      <path d="M10 32 80 3l70 29v14L80 76 10 46Z" fill="#22283c" stroke="#0c0e18" stroke-width="2"/>
      <path d="M80 62l70-30v14L80 76Z" fill="#30364a"/>
      <path d="M10 32 80 3l70 29-70 30Z" fill="#49516b" stroke="#707893" stroke-linejoin="round"/>
      <path d="M14 47l66 28 66-28" fill="none" stroke="currentColor" stroke-width="2"/>
      <path d="M18 42l27 11m13 6 4 2m4 1 4 2" stroke="currentColor" stroke-width="3"/>
      <path d="M95 59l41-17" stroke="#171d2c" stroke-width="6" stroke-dasharray="2 2"/>
    </g>`).join('');
  return `<svg class="rack" viewBox="0 0 160 120" aria-hidden="true">
    ${layers}
    <path d="M19 32 80 7l61 25-61 25Z" fill="#373e56" stroke="#535b74"/>
    <path d="M55 31l25-10 25 10-25 11Z" fill="currentColor" opacity=".22"/>
    <path d="M55 31l25-10 25 10-25 11ZM68 31l12-5 12 5-12 5Z" fill="none" stroke="currentColor" stroke-width="2"/>
  </svg>`;
}

// Servers are created once and then only updated, so that a click is never lost
// because its button was replaced in the meantime.
function serverElement(list, id) {
  let el = list.querySelector(`[data-server="${CSS.escape(id)}"]`);
  if (el) return el;
  el = document.createElement('article');
  el.className = 'server';
  el.dataset.server = id;
  el.innerHTML = `
    <svg class="wire" viewBox="0 0 100 50" preserveAspectRatio="none" aria-hidden="true">
      <path d="M100 0V9Q100 22 95 22H5Q0 22 0 35V50"/>
    </svg>
    ${rack()}
    <div class="box">
      <div class="box-head"><strong></strong><span class="leader" title="Raft leader: it puts every decision to a vote">Leader</span></div>
      <div class="app"><span class="lamp"></span><span class="app-text"><span class="app-state"></span><span class="note"></span></span></div>
      <button class="button power" type="button">Cut power</button>
    </div>`;
  el.querySelector('.power').dataset.power = id;
  el.querySelector('strong').textContent = serverName(id);
  list.append(el);
  return el;
}

export function renderDashboard(root, state) {
  const $ = (selector) => root.querySelector(selector);
  $('#login-section').hidden = state.authenticated;
  $('#main-section').hidden = !state.authenticated;
  if (!state.authenticated) {
    setText($('#login-error'), state.authError || '');
    return;
  }

  const story = describe(state);
  $('.story').dataset.tone = story.tone;
  setText($('#story-title'), story.title);
  setText($('#story-text'), story.text);
  setText($('#message'), state.message || '');

  const live = state.mode === 'live';
  $('#preview').hidden = live;
  $('#signout-btn').hidden = !live;
  $('#switch-preview').hidden = live;
  $('#open-app').hidden = !live;
  const snap = state.snapshot;
  const running = isTrafficRunning(state);
  const busy = isExperimentInProgress(state.activeExperiment);
  // The lab refuses a failure until everything is healthy and old traffic has ended.
  const canBreak = live && story.tone === 'ok' && !busy && !state.pendingAction && state.activeRun?.state !== 'draining';
  const samples = getSortedSamples(state);
  const latest = samples.at(-1);

  setText($('#users-text'), running && latest ? `${Math.round(latest.throughput)} requests / s` : running ? 'Starting traffic' : 'Traffic idle');
  $('.scene').dataset.flow = running ? 'on' : 'off';
  const trafficBtn = $('#traffic-btn');
  setText(trafficBtn, running ? 'Stop traffic' : 'Start traffic');
  trafficBtn.disabled = !live || !snap || busy || state.activeRun?.state === 'draining';

  for (const w of snap?.workers || []) {
    const view = serverView(w, state);
    const el = serverElement($('#servers'), w.workerId);
    el.dataset.power = view.power;
    el.dataset.app = view.app;
    el.querySelector('.leader').hidden = !view.leader;
    setText(el.querySelector('.app-state'), POWER_TEXT[view.power] || APP_TEXT[view.app]);
    setText(el.querySelector('.note'), view.note);
    const button = el.querySelector('.power');
    button.disabled = !canBreak || view.power !== 'on';
    const left = Math.ceil((Date.parse(state.activeExperiment?.deadline) - Date.now()) / 1000);
    setText(button, view.power === 'off' && left > 0 ? `Power returns in ${left} s` : 'Cut power');
  }
  for (const button of $('#break-buttons').children) button.disabled = !canBreak;
  $('#repair-btn').hidden = !(busy || state.activeExperiment?.state === 'failed');
  $('#repair-btn').disabled = state.activeExperiment?.state === 'restoring';

  const seconds = recentSeconds(state);
  setText($('#success-count'), seconds.length ? String(seconds.reduce((n, s) => n + s.ok, 0)) : '—');
  setText($('#failed-count'), seconds.length ? String(seconds.reduce((n, s) => n + s.failed, 0)) : '—');
  const top = Math.max(1, ...seconds.map((s) => s.ok + s.failed));
  $('#seconds').innerHTML = seconds.length === 0
    ? '<span class="no-traffic">Start traffic to see requests per second.</span>'
    : seconds.map((s, i) => `<span class="second${s.fault ? ' fault' : ''}" ${i === 0 ? `style="grid-column-start:${61 - seconds.length}"` : ''} title="${s.ok} worked, ${s.failed} failed">`
      + `${s.failed ? `<i class="failed" style="height:${(s.failed / top) * 100}%"></i>` : ''}<i style="height:${(s.ok / top) * 100}%"></i></span>`).join('');

  if (snap && !$('#details').hidden) renderDetails($, state, samples);
}

function renderDetails($, state, samples) {
  const snap = state.snapshot;
  const facts = [
    ['Leader', snap.leader ? serverName(snap.leader) : 'none'],
    ['Election', snap.term],
    ['Majority', snap.quorum ? 'yes' : 'no'],
    ['Plan version', snap.generation],
    ['Copies', (snap.services || []).map((s) => `${s.ready} of ${s.desired} ready`).join()],
    ['Cluster', shortId(snap.clusterId)],
  ];
  $('#facts').replaceChildren(...facts.flatMap(([name, value]) => {
    const dt = document.createElement('dt');
    const dd = document.createElement('dd');
    dt.textContent = name;
    dd.textContent = value;
    return [dt, dd];
  }));
  $('#latency-chart').innerHTML = renderLatencyChart(samples);
  $('#replica-breakdown').innerHTML = renderReplicaBreakdown(samples);
  $('#download-run-btn').disabled = samples.length === 0;

  const events = getSortedTimeline(state).filter((e) => EVENT_TEXT[e.type]).reverse();
  $('#timeline-list').replaceChildren(...events.map((e) => {
    const li = document.createElement('li');
    const time = document.createElement('time');
    const text = document.createElement('span');
    time.dateTime = e.at;
    time.textContent = new Date(e.at).toLocaleTimeString('en-GB');
    text.textContent = EVENT_TEXT[e.type](e.target);
    li.title = `${e.type} ${e.target ?? ''} at ${e.at}`;
    li.append(time, text);
    return li;
  }));
}
