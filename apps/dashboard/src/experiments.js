const WORKER_TARGETS = new Set(['w1', 'w2', 'w3']);
const LINK_TARGETS = new Set(['link12', 'link23', 'link13']);

/**
 * Validates and builds the exact JSON body expected by POST /api/v1/experiments.
 * Returns { payload } or { error }.
 */
export function buildExperimentRequest(input) {
  const action = input?.action;
  const durationSeconds = Number(input?.durationSeconds);

  if (!Number.isInteger(durationSeconds) || durationSeconds < 1 || durationSeconds > 60) {
    return { error: 'Duration must be an integer between 1 and 60 seconds.' };
  }

  switch (action) {
    case 'stopWorker': {
      if (!WORKER_TARGETS.has(input.target)) {
        return { error: 'Select worker w1, w2, or w3.' };
      }
      return { payload: { action, target: input.target, durationSeconds } };
    }
    case 'stopLeader': {
      return { payload: { action, target: 'current', durationSeconds } };
    }
    case 'isolateVoter': {
      const voterId = Number(input.target);
      if (!Number.isInteger(voterId) || voterId < 1 || voterId > 3) {
        return { error: 'Select voter 1, 2, or 3.' };
      }
      return { payload: { action, target: voterId, durationSeconds } };
    }
    case 'delayLink': {
      if (!LINK_TARGETS.has(input.target)) {
        return { error: 'Select a configured lab link (link12, link23, or link13).' };
      }
      const delayMs = Number(input.delayMs);
      if (!Number.isInteger(delayMs) || delayMs < 1 || delayMs > 500) {
        return { error: 'Delay must be an integer between 1 and 500 ms.' };
      }
      return { payload: { action, target: input.target, durationSeconds, delayMs } };
    }
    case 'cpuPressure': {
      if (!WORKER_TARGETS.has(input.target)) {
        return { error: 'Select worker w1, w2, or w3.' };
      }
      const percent = Number(input.percent);
      if (!Number.isInteger(percent) || percent < 1 || percent > 80) {
        return { error: 'CPU pressure must be between 1 and 80 percent.' };
      }
      return { payload: { action, target: input.target, durationSeconds, percent } };
    }
    case 'memoryPressure': {
      if (!WORKER_TARGETS.has(input.target)) {
        return { error: 'Select worker w1, w2, or w3.' };
      }
      const percent = Number(input.percent);
      if (!Number.isInteger(percent) || percent < 1 || percent > 70) {
        return { error: 'Memory pressure must be between 1 and 70 percent.' };
      }
      return { payload: { action, target: input.target, durationSeconds, percent } };
    }
    case 'trafficSpike': {
      const runId = String(input.target || '').trim();
      if (!runId) {
        return { error: 'Start a traffic run before triggering a traffic spike.' };
      }
      const rate = Number(input.rate);
      if (!Number.isInteger(rate) || rate < 1 || rate > 100) {
        return { error: 'Spike rate must be between 1 and 100 req/s.' };
      }
      return { payload: { action, target: runId, durationSeconds, rate } };
    }
    default:
      return { error: `Unknown experiment action: ${action}` };
  }
}

export function isExperimentInProgress(exp) {
  if (!exp) return false;
  return exp.state === 'pending' || exp.state === 'active' || exp.state === 'restoring';
}

/** A complete request for one click: it picks a target where the fault matters. */
export function quickExperiment(action, snapshot, { target, runId, durationSeconds = 20 } = {}) {
  const busy = snapshot.workers.find((w) => w.health === 'ready' && w.replicas.some((r) => r.ready))?.workerId;
  const leader = snapshot.leader;
  const other = (leader % 3) + 1;
  const choice = {
    stopWorker: { target: target ?? busy },
    stopLeader: {},
    isolateVoter: { target: other },
    delayLink: { target: `link${Math.min(leader, other)}${Math.max(leader, other)}`, delayMs: 150 },
    cpuPressure: { target: busy, percent: 80 },
    memoryPressure: { target: busy, percent: 35 },
    trafficSpike: { target: runId, rate: 100 },
  }[action];
  return buildExperimentRequest({ action, durationSeconds, ...choice });
}
