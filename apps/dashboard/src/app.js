import {
  applyClusterSnapshot,
  applyRunHistory,
  applyStreamEvent,
  buildDownloadableRunReport,
  createInitialState,
  evaluateStaleness,
} from './state.js';
import { renderDashboard } from './render.js';
import { isExperimentInProgress, quickExperiment } from './experiments.js';
import { isTrafficRunning } from './story.js';

const HEARTBEAT_INTERVAL_MS = 5_000;

function newIdempotencyKey() {
  if (typeof crypto !== 'undefined' && crypto.randomUUID) {
    return crypto.randomUUID();
  }
  return `op-${Date.now()}-${Math.random().toString(16).slice(2)}`;
}

export class DashboardApp {
  constructor(root) {
    this.root = root;
    this.state = createInitialState();
    this.eventSource = null;
    this.staleTimer = null;
    this.heartbeatTimer = null;
    this.lastHeartbeatMs = 0;
    this.fetchInFlight = null;
    this.fetchPending = false;
  }

  async init() {
    this.bindControls();

    const params = new URLSearchParams(window.location.search);
    const mode = params.get('mode');
    const previewLink = this.root.querySelector('#switch-preview');
    previewLink.href = mode === 'fixture' ? '?mode=replay' : '?mode=fixture';
    previewLink.textContent = mode === 'fixture' ? 'Show failure' : 'Show healthy cluster';
    if (mode === 'fixture') {
      await this.loadFixtureMode();
    } else if (mode === 'replay') {
      await this.loadFailoverReplay();
    } else {
      // A link with the code signs in by itself. The part after # is never sent.
      const code = new URLSearchParams(window.location.hash.slice(1)).get('code');
      if (code) {
        window.history.replaceState(null, '', window.location.pathname);
        await this.signIn(code);
      } else {
        await this.startLiveMode();
      }
    }

    this.staleTimer = window.setInterval(() => {
      if (document.hidden || this.state.mode === 'fixture') return;
      const becameStale = evaluateStaleness(this.state, Date.now());
      if (becameStale || isExperimentInProgress(this.state.activeExperiment)) {
        this.render();
      }
    }, 1000);
  }

  bindControls() {
    const $ = (selector) => this.root.querySelector(selector);
    $('#login-form').addEventListener('submit', async (e) => {
      e.preventDefault();
      await this.signIn($('#invite-token').value.trim());
      $('#invite-token').value = '';
    });
    $('#signout-btn').addEventListener('click', () => this.signOutSession());
    $('#details-btn').addEventListener('click', (e) => {
      const details = $('#details');
      details.hidden = !details.hidden;
      e.currentTarget.setAttribute('aria-expanded', String(!details.hidden));
      this.render();
      if (!details.hidden) details.scrollIntoView({ block: 'nearest' });
    });
    $('#traffic-btn').addEventListener('click', () => this.act(() => (
      isTrafficRunning(this.state) ? this.stopTraffic() : this.startTraffic())));
    $('#servers').addEventListener('click', (e) => {
      const target = e.target.closest('button[data-power]')?.dataset.power;
      if (target) this.act(() => this.breakIt('stopWorker', target));
    });
    $('#break-buttons').addEventListener('click', (e) => {
      const action = e.target.closest('button')?.dataset.action;
      if (action) this.act(() => this.breakIt(action));
    });
    $('#repair-btn').addEventListener('click', () => this.act(() => this.send('POST', '/api/v1/restore', {})));
    $('#download-run-btn').addEventListener('click', () => this.downloadRunSummary());
  }

  async signIn(token) {
    if (!token) return;
    this.state.authError = null;
    try {
      await this.send('POST', '/api/v1/session', { token });
      this.state.authenticated = true;
      await this.startLiveMode();
    } catch (err) {
      this.state.authError = `${err.message}. Start the lab again to get a new code.`;
      this.render();
    }
  }

  /** Runs one user action. Buttons stay disabled until it has finished. */
  async act(action) {
    if (this.state.pendingAction) return;
    this.state.pendingAction = true;
    this.state.message = null;
    this.render();
    try {
      await action();
      await this.fetchSnapshotAndRun();
    } catch (err) {
      this.state.message = err.message;
    }
    this.state.pendingAction = false;
    this.render();
  }

  async send(method, path, body) {
    let res;
    try {
      res = await fetch(path, {
        method,
        credentials: 'same-origin',
        headers: { 'Content-Type': 'application/json', 'Idempotency-Key': newIdempotencyKey() },
        body: body === undefined ? undefined : JSON.stringify(body),
      });
    } catch {
      throw new Error('AETHER does not answer');
    }
    const data = await res.json().catch(() => null);
    if (!res.ok) throw new Error(data?.message || `The request was refused (${res.status})`);
    return data;
  }

  setting(id) {
    const input = this.root.querySelector(id);
    if (!input.checkValidity() || input.value === '') throw new Error(`“${input.labels[0].textContent.trim()}” must be between ${input.min} and ${input.max}`);
    return Number(input.value);
  }

  startTraffic() {
    this.state.lastExperiment = null;
    return this.send('POST', '/api/v1/runs', { workload: 'tickets.list', rate: this.setting('#traffic-rate'), durationSeconds: 600 });
  }

  stopTraffic() {
    return this.send('DELETE', `/api/v1/runs/${encodeURIComponent(this.state.activeRun.runId)}`);
  }

  async breakIt(action, target) {
    const durationSeconds = this.setting('#fault-seconds');
    // Without users nobody would notice the failure.
    if (!isTrafficRunning(this.state)) {
      await this.startTraffic();
      await this.fetchSnapshotAndRun();
      await new Promise((done) => setTimeout(done, 3000));
    }
    const built = quickExperiment(action, this.state.snapshot, { target, runId: this.state.activeRun?.runId, durationSeconds });
    if (built.error) throw new Error(built.error);
    this.state.activeExperiment = await this.send('POST', '/api/v1/experiments', built.payload);
    this.state.lastExperiment = this.state.activeExperiment;
  }

  async signOutSession() {
    this.stopLiveConnections();
    await this.send('DELETE', '/api/v1/session').catch(() => {});
    this.state = createInitialState();
    this.state.authenticated = false;
    this.render();
  }

  downloadRunSummary() {
    const report = buildDownloadableRunReport(this.state);
    const filename = `aether-run-${report.runId || 'snapshot'}.json`;
    const blob = new Blob([JSON.stringify(report, null, 2)], { type: 'application/json' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    a.remove();
    URL.revokeObjectURL(url);
  }

  stopLiveConnections() {
    if (this.eventSource) {
      this.eventSource.close();
      this.eventSource = null;
    }
    if (this.heartbeatTimer) {
      window.clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    this.state.connected = false;
  }

  async loadFixtureMode() {
    this.stopLiveConnections();
    this.state = createInitialState();
    this.state.mode = 'fixture';
    this.state.authenticated = true;

    const [dashRes, streamRes] = await Promise.all([
      fetch('./fixtures/dashboard.json'),
      fetch('./fixtures/stream.json'),
    ]);
    const snapshot = await dashRes.json();
    const streamFixture = await streamRes.json();

    applyClusterSnapshot(this.state, snapshot, Date.now());
    if (streamFixture.runAfterRefresh) {
      applyRunHistory(this.state, streamFixture.runAfterRefresh);
    }
    if (Array.isArray(streamFixture.events)) {
      for (const ev of streamFixture.events) {
        applyStreamEvent(this.state, ev, Date.now());
      }
    }
    this.render();
  }

  async loadFailoverReplay() {
    this.stopLiveConnections();
    this.state = createInitialState();
    this.state.mode = 'fixture';
    this.state.authenticated = true;

    const res = await fetch('./fixtures/recovery-demo.json');
    const demo = await res.json();
    applyClusterSnapshot(this.state, demo.snapshot, Date.now());
    applyRunHistory(this.state, demo.run);
    this.render();
  }

  async startLiveMode() {
    this.stopLiveConnections();
    this.state.mode = 'live';
    const ok = await this.fetchSnapshotAndRun();
    if (!ok) {
      this.render();
      return;
    }

    this.connectSSE();
    this.heartbeatTimer = window.setInterval(() => {
      if (this.state.authenticated && this.state.mode === 'live') {
        this.keepSession();
      }
    }, HEARTBEAT_INTERVAL_MS);
    this.render();
  }

  // Also called for every event: in a background tab the browser slows timers down
  // to one per minute, and the session would end after 15 seconds.
  keepSession() {
    if (Date.now() - this.lastHeartbeatMs < HEARTBEAT_INTERVAL_MS - 1000) return;
    this.lastHeartbeatMs = Date.now();
    fetch('/api/v1/session/heartbeat', { method: 'POST', credentials: 'same-origin' }).catch(() => {});
  }

  async fetchSnapshotAndRun() {
    if (this.fetchInFlight) {
      this.fetchPending = true;
      return this.fetchInFlight;
    }
    this.fetchInFlight = this._doFetchSnapshotAndRun();
    try {
      const ok = await this.fetchInFlight;
      if (this.fetchPending) {
        this.fetchPending = false;
        this.fetchInFlight = null;
        return await this.fetchSnapshotAndRun();
      }
      return ok;
    } finally {
      this.fetchInFlight = null;
    }
  }

  async _doFetchSnapshotAndRun() {
    try {
      const res = await fetch('/api/v1/cluster', { credentials: 'same-origin' });
      if (res.status === 401) {
        this.state.authenticated = false;
        this.stopLiveConnections();
        return false;
      }
      if (!res.ok) {
        this.state.stale = true;
        this.state.staleReason = `Cluster snapshot failed (${res.status})`;
        return false;
      }
      const snapshot = await res.json();
      this.state.authenticated = true;
      applyClusterSnapshot(this.state, snapshot, Date.now());

      if (snapshot.runId) {
        const runRes = await fetch(`/api/v1/runs/${encodeURIComponent(snapshot.runId)}`, {
          credentials: 'same-origin',
        });
        if (runRes.ok) {
          const runData = await runRes.json();
          applyRunHistory(this.state, runData);
        }
      }

      if (snapshot.experimentId) {
        const expRes = await fetch(`/api/v1/experiments/${encodeURIComponent(snapshot.experimentId)}`, {
          credentials: 'same-origin',
        });
        if (expRes.ok) {
          this.state.activeExperiment = await expRes.json();
        }
      } else {
        this.state.activeExperiment = null;
      }

      if (this.state.activeExperiment) this.state.lastExperiment = this.state.activeExperiment;
      return true;
    } catch {
      this.state.stale = true;
      this.state.staleReason = 'Unable to reach /api/v1/cluster';
      return false;
    }
  }

  connectSSE() {
    if (!this.state.streamId) return;
    if (this.eventSource) {
      this.eventSource.close();
    }
    const url = `/api/v1/events?streamId=${encodeURIComponent(this.state.streamId)}&after=${encodeURIComponent(this.state.cursor)}`;
    const es = new EventSource(url, { withCredentials: true });
    this.eventSource = es;

    es.onopen = () => {
      this.state.connected = true;
      this.state.lastEventAtMs = Date.now();
      this.state.stale = false;
      this.render();
    };

    es.onerror = () => {
      this.state.connected = false;
      this.render();
    };

    es.onmessage = async (msg) => {
      this.keepSession();
      let event;
      try {
        event = JSON.parse(msg.data);
      } catch {
        return;
      }
      const result = applyStreamEvent(this.state, event, Date.now());
      if (result.action === 'reset') {
        await this.fetchSnapshotAndRun();
        this.connectSSE();
      } else if (result.action === 'refetch_cluster') {
        await this.fetchSnapshotAndRun();
      }
      this.render();
    };
  }

  render() {
    renderDashboard(this.root, this.state);
  }
}

if (typeof document !== 'undefined') {
  const root = document.getElementById('app');
  if (root) {
    const app = new DashboardApp(root);
    app.init();
  }
}
