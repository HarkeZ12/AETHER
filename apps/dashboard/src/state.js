export const STALE_THRESHOLD_MS = 10_000;

const REFETCH_EVENT_TYPES = new Set([
  'worker.stale',
  'worker.ready',
  'worker.updated',
  'worker.degraded',
  'route.removed',
  'route.added',
  'assignment.committed',
  'replica.ready',
  'raft.leaderChanged',
  'run.started',
  'run.finished',
  'experiment.started',
  'experiment.restoring',
  'experiment.restored',
  'experiment.failed',
]);

export function createInitialState() {
  return {
    mode: 'live', // 'live' | 'fixture'
    authenticated: true,
    authError: null,
    snapshot: null,
    streamId: null,
    cursor: 0,
    connected: false,
    lastEventAtMs: null,
    stale: false,
    staleReason: null,
    activeRun: null,
    activeExperiment: null,
    lastExperiment: null, // stays after the repair, to tell how it went
    message: null,
    pendingAction: false,
    samplesBySeq: new Map(),
    timelineByKey: new Map(),
  };
}

export function applyClusterSnapshot(state, snapshot, nowMs = Date.now()) {
  const streamChanged = state.streamId !== null && snapshot.streamId !== state.streamId;
  state.snapshot = snapshot;
  state.streamId = snapshot.streamId;
  if (streamChanged || snapshot.cursor > state.cursor) {
    state.cursor = snapshot.cursor;
  }
  state.lastEventAtMs = nowMs;
  state.stale = false;
  state.staleReason = null;
  return { streamChanged };
}

export function applyRunHistory(state, runData) {
  if (!runData || !runData.runId) {
    return;
  }
  const sameRun = state.activeRun && state.activeRun.runId === runData.runId;
  if (!sameRun) {
    state.samplesBySeq.clear();
  }
  state.activeRun = {
    runId: runData.runId,
    state: runData.state,
    summary: runData.summary ?? null,
  };

  if (Array.isArray(runData.samples)) {
    for (const sample of runData.samples) {
      if (sample && typeof sample.seq === 'number') {
        state.samplesBySeq.set(sample.seq, sample);
      }
    }
  }

  if (Array.isArray(runData.timeline)) {
    for (const entry of runData.timeline) {
      mergeTimelineEntry(state, entry);
    }
  }
}

export function mergeTimelineEntry(state, entry) {
  if (!entry || typeof entry.seq !== 'number') {
    return false;
  }
  const sid = entry.streamId || state.streamId || 'default';
  const key = `${sid}:${entry.seq}`;
  if (state.timelineByKey.has(key)) {
    return false;
  }
  state.timelineByKey.set(key, { ...entry, streamId: sid });
  return true;
}

/**
 * Processes one SSE event according to API.md rules.
 * Returns { action: 'none' | 'refetch_cluster' | 'reset', duplicate?: boolean }.
 */
export function applyStreamEvent(state, event, nowMs = Date.now()) {
  if (!event || typeof event.seq !== 'number') {
    return { action: 'none' };
  }

  state.lastEventAtMs = nowMs;
  state.stale = false;
  state.staleReason = null;

  if (event.type === 'reset') {
    return { action: 'reset' };
  }

  // Ignore duplicates (seq <= cursor)
  if (event.seq <= state.cursor) {
    return { action: 'none', duplicate: true };
  }

  // Detect sequence gap -> require snapshot refresh & reconnect
  if (state.cursor > 0 && event.seq > state.cursor + 1) {
    return { action: 'reset', gap: true };
  }

  // Always advance SSE cursor using event.seq (never sample.seq)
  state.cursor = event.seq;

  if (event.type === 'heartbeat') {
    return { action: 'none' };
  }

  if (event.type === 'traffic.sample') {
    if (event.payload && typeof event.payload.seq === 'number') {
      if (event.runId && (!state.activeRun || state.activeRun.runId !== event.runId)) {
        state.samplesBySeq.clear();
        state.activeRun = { runId: event.runId, state: 'running', summary: null };
      }
      state.samplesBySeq.set(event.payload.seq, event.payload);
    }
    return { action: 'none' };
  }

  mergeTimelineEntry(state, { ...event, streamId: state.streamId });

  if (REFETCH_EVENT_TYPES.has(event.type)) {
    return { action: 'refetch_cluster' };
  }

  return { action: 'none' };
}

export function evaluateStaleness(state, nowMs = Date.now()) {
  if (state.lastEventAtMs === null) {
    return state.stale;
  }
  const ageMs = nowMs - state.lastEventAtMs;
  if (ageMs >= STALE_THRESHOLD_MS) {
    state.stale = true;
    state.staleReason = `No updates received for ${Math.floor(ageMs / 1000)}s`;
    return true;
  }
  return false;
}

export function getSortedSamples(state) {
  return Array.from(state.samplesBySeq.values()).sort((a, b) => a.seq - b.seq);
}

export function getSortedTimeline(state) {
  return Array.from(state.timelineByKey.values()).sort((a, b) => {
    if (a.at !== b.at) {
      return a.at < b.at ? -1 : 1;
    }
    return a.seq - b.seq;
  });
}

function parseTimeMs(iso) {
  if (!iso) return null;
  const ms = Date.parse(iso);
  return Number.isNaN(ms) ? null : ms;
}

/**
 * Computes recovery milestones for the latest fault in the run, answering:
 * 1) What failed? 2) What did users experience? 3) When was the system healthy again?
 */
export function computeRecoverySummary(state) {
  const timeline = getSortedTimeline(state);
  const samples = getSortedSamples(state);

  // Pick the latest experiment.started (or latest worker.stale if no experiment exists)
  // so a second experiment in the same run is summarized instead of the first.
  let faultIdx = -1;
  for (let i = timeline.length - 1; i >= 0; i--) {
    if (timeline[i].type === 'experiment.started') {
      faultIdx = i;
      break;
    }
  }
  if (faultIdx === -1) {
    for (let i = timeline.length - 1; i >= 0; i--) {
      if (timeline[i].type === 'worker.stale') {
        faultIdx = i;
        break;
      }
    }
  }

  const faultEv = faultIdx >= 0 ? timeline[faultIdx] : null;
  const faultMs = parseTimeMs(faultEv?.at);
  const afterFaultSlice = faultIdx >= 0 ? timeline.slice(faultIdx) : timeline;

  const afterFault = (type) => afterFaultSlice.find((e) => e.type === type) || null;

  const detectedEv = afterFault('worker.stale') || afterFault('route.removed');
  const routeRemovedEv = afterFault('route.removed');
  const fullRecoveryEv = afterFault('route.added') || afterFault('replica.ready');
  const restoredEv = afterFault('experiment.restored');

  let totalSuccess = 0;
  let totalErrors = 0;
  let totalTimeouts = 0;
  let totalSkipped = 0;
  let peakP99Ms = null;
  let firstSuccessAfterFaultAt = null;

  for (const s of samples) {
    const sampleEndMs = parseTimeMs(s.lastSuccessAt) ?? parseTimeMs(s.firstSuccessAt);
    const inFaultWindow = faultMs === null || sampleEndMs === null || sampleEndMs >= faultMs;
    if (!inFaultWindow) {
      continue;
    }

    totalSuccess += s.success || 0;
    totalErrors += s.errors || 0;
    totalTimeouts += s.timeouts || 0;
    totalSkipped += s.skipped || 0;
    if (s.p99Ms !== null && s.p99Ms !== undefined) {
      peakP99Ms = peakP99Ms === null ? s.p99Ms : Math.max(peakP99Ms, s.p99Ms);
    }
    if (faultMs !== null && !firstSuccessAfterFaultAt) {
      const firstMs = parseTimeMs(s.firstSuccessAt);
      const lastMs = parseTimeMs(s.lastSuccessAt);
      if (firstMs !== null && firstMs >= faultMs) {
        firstSuccessAfterFaultAt = s.firstSuccessAt;
      } else if (lastMs !== null && lastMs >= faultMs) {
        firstSuccessAfterFaultAt = s.lastSuccessAt;
      }
    }
  }

  const deltaMs = (iso) => {
    const ms = parseTimeMs(iso);
    if (faultMs === null || ms === null) return null;
    return Math.max(0, ms - faultMs);
  };

  const uninterrupted = faultEv !== null && totalSuccess > 0 && totalErrors === 0 && totalTimeouts === 0;
  const noReplicaAffected = faultEv !== null && !routeRemovedEv && !fullRecoveryEv && restoredEv !== null;

  return {
    fault: faultEv ? { type: faultEv.type, target: faultEv.target, at: faultEv.at } : null,
    detected: detectedEv ? { at: detectedEv.at, deltaMs: deltaMs(detectedEv.at) } : null,
    routeChanged: routeRemovedEv ? { at: routeRemovedEv.at, deltaMs: deltaMs(routeRemovedEv.at) } : null,
    firstSuccessAfterFault: firstSuccessAfterFaultAt
      ? { at: firstSuccessAfterFaultAt, deltaMs: deltaMs(firstSuccessAfterFaultAt) }
      : null,
    fullRecovery: fullRecoveryEv ? { type: fullRecoveryEv.type, target: fullRecoveryEv.target, at: fullRecoveryEv.at, deltaMs: deltaMs(fullRecoveryEv.at) } : null,
    restored: restoredEv ? { at: restoredEv.at, deltaMs: deltaMs(restoredEv.at) } : null,
    noReplicaAffected,
    uninterrupted,
    impact: {
      success: totalSuccess,
      errors: totalErrors,
      timeouts: totalTimeouts,
      skipped: totalSkipped,
      peakP99Ms,
    },
  };
}

export function buildDownloadableRunReport(state) {
  return {
    exportedAt: new Date().toISOString(),
    clusterId: state.snapshot?.clusterId ?? null,
    runId: state.activeRun?.runId ?? state.snapshot?.runId ?? null,
    state: state.activeRun?.state ?? null,
    summary: state.activeRun?.summary ?? null,
    recovery: computeRecoverySummary(state),
    samples: getSortedSamples(state),
    timeline: getSortedTimeline(state),
  };
}
