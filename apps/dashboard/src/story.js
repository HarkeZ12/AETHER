import { computeRecoverySummary, getSortedSamples } from './state.js';
import { isExperimentInProgress } from './experiments.js';

// Turns the cluster's state into what a person watching needs to know.

export function serverName(id) {
  const n = String(id ?? '').match(/\d+$/);
  return n ? `Server ${n[0]}` : String(id ?? '');
}

const seconds = (ms) => `${(ms / 1000).toFixed(1)} s`;

export function isTrafficRunning(state) {
  return state.activeRun?.state === 'running';
}

/** What one server looks like: power 'on' | 'off' | 'starting' | 'lost', app 'running' | 'starting' | 'none'. */
export function serverView(worker, state) {
  const exp = isExperimentInProgress(state.activeExperiment) ? state.activeExperiment : null;
  const hit = exp && String(exp.target).replace(/^w/, '') === String(worker.workerId).replace(/^w/, '');
  let power = 'on';
  if (hit && exp.action === 'stopWorker') {
    power = exp.state === 'restoring' ? (worker.health === 'ready' ? 'on' : 'starting') : 'off';
  } else if (worker.health !== 'ready') {
    power = 'lost';
  }
  const replicas = power === 'on' ? worker.replicas || [] : [];
  const app = replicas.some((r) => r.ready) ? 'running' : replicas.length > 0 ? 'starting' : 'none';

  let note = '';
  if (hit && exp.state !== 'restoring') {
    note = {
      stopLeader: 'Raft is stopped here',
      isolateVoter: 'Cut off from the others',
      cpuPressure: 'CPU is overloaded',
      memoryPressure: 'Memory is filling up',
    }[exp.action] || '';
  }
  return { power, app, note, leader: power === 'on' && state.snapshot?.leader === worker.voterId };
}

function faultTitle(exp) {
  const server = serverName(exp.target);
  switch (exp.action) {
    case 'stopWorker': return `${server} lost power`;
    case 'stopLeader': return `${server} was the leader and is out`;
    case 'isolateVoter': return `${server} cannot reach the others`;
    case 'delayLink': {
      const [a, b] = String(exp.target).slice(-2);
      return `Servers ${a} and ${b} have a slow connection`;
    }
    case 'cpuPressure': return `${server} is overloaded`;
    case 'memoryPressure': return `${server} is running out of memory`;
    case 'trafficSpike': return 'Traffic just jumped';
    default: return 'Something broke';
  }
}

function whatHappened(exp, rec, state, done) {
  switch (exp.action) {
    case 'stopWorker': {
      if (!rec.routeChanged) return done || rec.detected ? 'The app was not running there.' : '';
      const moved = `Traffic moved away after ${seconds(rec.routeChanged.deltaMs)}.`;
      return rec.fullRecovery
        ? `${moved} A new copy took over after ${seconds(rec.fullRecovery.deltaMs)}.`
        : `${moved} A new copy is on its way.`;
    }
    case 'stopLeader': {
      const leader = state.snapshot?.leader;
      if (!done && (!leader || String(leader) === String(exp.target))) return 'The other two are electing a new leader.';
      return leader ? `${serverName(leader)} leads now.` : '';
    }
    case 'isolateVoter': return done ? '' : 'The other two still agree, so work goes on.';
    case 'delayLink': return done ? '' : 'Requests do not use that connection.';
    case 'trafficSpike': return done ? '' : 'The same two copies are handling all of it.';
    default: return done ? '' : 'The app has its own share that nothing else can take.';
  }
}

function impact(rec) {
  const failed = rec.impact.errors + rec.impact.timeouts;
  if (failed + rec.impact.success === 0) return '';
  if (failed === 0) return 'No request failed.';
  return `${failed} of ${failed + rec.impact.success} requests failed.`;
}

/** The sentence at the top: { tone: 'ok' | 'fault' | 'lost', title, text }. */
export function describe(state) {
  const snap = state.snapshot;
  if (!snap) return { tone: 'lost', title: 'Connecting', text: '' };
  if (state.stale) return { tone: 'lost', title: 'No news from AETHER', text: 'What you see below may be out of date.' };

  const rec = computeRecoverySummary(state);
  const exp = state.activeExperiment || state.lastExperiment;
  const join = (...parts) => parts.filter(Boolean).join(' ');
  if (isExperimentInProgress(exp) && exp === state.activeExperiment) {
    const title = exp.state === 'restoring' ? 'Repairing the servers' : faultTitle(exp);
    return { tone: 'fault', title, text: join(whatHappened(exp, rec, state, false), impact(rec)) };
  }
  if (state.activeExperiment?.state === 'failed') {
    return { tone: 'fault', title: 'The repair did not work', text: 'Press “Repair now” to try again.' };
  }
  if (!snap.quorum) {
    return { tone: 'fault', title: 'The servers cannot agree', text: 'The app keeps running, but it cannot be moved until two of the three agree.' };
  }
  const silent = (snap.workers || []).find((w) => w.health !== 'ready');
  if (silent) {
    return { tone: 'fault', title: `${serverName(silent.workerId)} does not answer`, text: 'If it stays silent, its work moves to another server.' };
  }
  const service = snap.services?.[0];
  if (service && service.ready < service.desired) {
    return { tone: 'fault', title: 'A copy of the app is missing', text: `${service.ready} of ${service.desired} copies are running.` };
  }
  if (state.lastExperiment && rec.fault) {
    return { tone: 'ok', title: 'Everything is back', text: join(whatHappened(state.lastExperiment, rec, state, true), impact(rec)) };
  }
  const copies = service ? `The app runs on ${service.ready} servers.` : '';
  return { tone: 'ok', title: 'Everything works', text: join(copies, isTrafficRunning(state) ? impact(rec) : '') };
}

/** The last minute, one entry per second: { ok, failed, fault }. */
export function recentSeconds(state, count = 60) {
  const samples = getSortedSamples(state).slice(-count);
  const faultMs = Date.parse(computeRecoverySummary(state).fault?.at ?? '');
  let marked = false;
  return samples.map((s, i) => {
    const end = Date.parse(s.lastSuccessAt ?? '');
    const fault = !marked && end >= faultMs && i > 0;
    if (end >= faultMs) marked = true;
    return { ok: s.success || 0, failed: (s.errors || 0) + (s.timeouts || 0), fault };
  });
}
