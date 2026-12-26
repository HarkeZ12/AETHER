import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import {
  STALE_THRESHOLD_MS,
  applyClusterSnapshot,
  applyRunHistory,
  applyStreamEvent,
  createInitialState,
  evaluateStaleness,
  getSortedSamples,
  getSortedTimeline,
} from '../src/state.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(__dirname, '../../..');

function readFixture(name) {
  const full = path.join(repoRoot, 'docs', 'fixtures', name);
  return JSON.parse(fs.readFileSync(full, 'utf8'));
}

test('applies dashboard and stream fixtures with deduplicated merge on refresh', () => {
  const dash = readFixture('dashboard.json');
  const stream = readFixture('stream.json');

  const state = createInitialState();
  const t0 = 1_000_000;

  applyClusterSnapshot(state, dash, t0);
  assert.equal(state.streamId, 's1');
  assert.equal(state.cursor, 40);
  assert.equal(state.snapshot.leader, 2);
  assert.equal(state.snapshot.workers.length, 3);
  assert.equal(state.stale, false);

  // Merge run history after refresh
  applyRunHistory(state, stream.runAfterRefresh);
  assert.equal(getSortedSamples(state).length, 1);
  assert.equal(getSortedTimeline(state).length, 1);

  // Overlapping stream delivery (seq 41 already in runAfterRefresh.timeline, seq 42 has sample seq 1)
  const res41 = applyStreamEvent(state, stream.events[0], t0 + 1000);
  assert.equal(res41.action, 'refetch_cluster');
  assert.equal(state.cursor, 41);
  assert.equal(getSortedTimeline(state).length, 1); // deduplicated by (streamId, seq)

  const res42 = applyStreamEvent(state, stream.events[1], t0 + 1001);
  assert.equal(res42.action, 'none'); // traffic.sample applied inline without cluster refetch
  assert.equal(state.cursor, 42); // cursor tracks event seq, never sample.seq (1)
  assert.equal(getSortedSamples(state).length, 1); // deduplicated by sample.seq

  // Duplicate event seq <= cursor is ignored
  const dup = applyStreamEvent(state, stream.events[1], t0 + 1500);
  assert.equal(dup.duplicate, true);
  assert.equal(dup.action, 'none');
});

test('marks monitoring view stale after 10s without events and clears on heartbeat', () => {
  const dash = readFixture('dashboard.json');
  const state = createInitialState();
  const t0 = 2_000_000;

  applyClusterSnapshot(state, dash, t0);
  assert.equal(evaluateStaleness(state, t0 + STALE_THRESHOLD_MS - 1), false);
  assert.equal(state.stale, false);

  assert.equal(evaluateStaleness(state, t0 + STALE_THRESHOLD_MS), true);
  assert.equal(state.stale, true);

  // Heartbeat refreshes liveness without requesting a cluster refetch
  const hb = applyStreamEvent(
    state,
    { seq: 41, at: '2026-12-25T12:00:11Z', type: 'heartbeat', target: null, runId: null, experimentId: null },
    t0 + STALE_THRESHOLD_MS + 500,
  );
  assert.equal(hb.action, 'none');
  assert.equal(state.stale, false);
  assert.equal(state.cursor, 41);
});

test('requests reset on sequence gap or explicit reset event', () => {
  const dash = readFixture('dashboard.json');
  const state = createInitialState();
  const t0 = 3_000_000;

  applyClusterSnapshot(state, dash, t0);
  assert.equal(state.cursor, 40);

  // Gap: jumped from 40 to 45
  const gapRes = applyStreamEvent(
    state,
    { seq: 45, at: '2026-12-25T12:00:05Z', type: 'worker.stale', target: 'w1', runId: 'r1', experimentId: null },
    t0 + 5000,
  );
  assert.equal(gapRes.action, 'reset');
  assert.equal(gapRes.gap, true);

  // Explicit reset event
  const resetRes = applyStreamEvent(
    state,
    { seq: 41, at: '2026-12-25T12:00:06Z', type: 'reset', target: null, runId: null, experimentId: null },
    t0 + 6000,
  );
  assert.equal(resetRes.action, 'reset');
});

import {
  buildDownloadableRunReport,
  computeRecoverySummary,
} from '../src/state.js';
import {
  renderLatencyChart,
  renderReplicaBreakdown,
} from '../src/charts.js';

test('computes recovery milestones, impact, and downloadable report from failover demo', () => {
  const demoPath = path.join(__dirname, '..', 'fixtures', 'recovery-demo.json');
  const demo = JSON.parse(fs.readFileSync(demoPath, 'utf8'));

  const state = createInitialState();
  applyClusterSnapshot(state, demo.snapshot, Date.now());
  applyRunHistory(state, demo.run);

  const rec = computeRecoverySummary(state);
  assert.equal(rec.fault.type, 'experiment.started');
  assert.equal(rec.fault.target, 'w1');
  assert.equal(rec.routeChanged.deltaMs, 280);
  assert.equal(rec.fullRecovery.type, 'route.added');
  assert.equal(rec.fullRecovery.target, 'p3');
  assert.equal(rec.fullRecovery.deltaMs, 5350);
  assert.equal(rec.uninterrupted, false);
  assert.equal(rec.impact.errors, 2);
  assert.equal(rec.impact.timeouts, 1);
  assert.equal(rec.impact.peakP99Ms, 2000);

  const report = buildDownloadableRunReport(state);
  assert.equal(report.runId, 'r-demo');
  assert.equal(report.samples.length, 10);
  assert.equal(report.timeline.length, 6);
  assert.equal(report.recovery.fullRecovery.target, 'p3');

  // Verify SVG chart renderers produce valid output
  assert.match(renderLatencyChart(report.samples), /<svg /);
  assert.match(renderReplicaBreakdown(report.samples), /p3/);
});

test('marks uninterrupted service when fault occurs with zero errors and timeouts', () => {
  const state = createInitialState();
  applyClusterSnapshot(state, { streamId: 's2', cursor: 1, at: '2026-12-25T12:00:00Z', workers: [], services: [] }, Date.now());
  applyRunHistory(state, {
    runId: 'r-clean',
    state: 'running',
    samples: [
      { seq: 1, elapsedMs: 1000, success: 10, errors: 0, timeouts: 0, throughput: 10, p50Ms: 10, p95Ms: 15, p99Ms: 18, skipped: 0, byReplica: { p2: 10 }, firstSuccessAt: '2026-12-25T12:00:01.050Z', lastSuccessAt: '2026-12-25T12:00:01.950Z' },
    ],
    timeline: [
      { seq: 2, at: '2026-12-25T12:00:01.000Z', type: 'experiment.started', target: 'w1', runId: 'r-clean', experimentId: 'e2', streamId: 's2' },
    ],
  });

  const rec = computeRecoverySummary(state);
  assert.equal(rec.uninterrupted, true);
  assert.equal(rec.firstSuccessAfterFault.deltaMs, 50);
});

import { buildExperimentRequest, isExperimentInProgress } from '../src/experiments.js';

test('builds and validates all 7 experiment requests matching experiments.json fixture', () => {
  const fixture = readFixture('experiments.json');
  for (const expected of fixture.requests) {
    const built = buildExperimentRequest(expected);
    assert.equal(built.error, undefined, `unexpected error for ${expected.action}: ${built.error}`);
    assert.deepEqual(built.payload, expected);
  }

  // Reject out-of-bound inputs
  assert.ok(buildExperimentRequest({ action: 'stopWorker', target: 'w1', durationSeconds: 61 }).error);
  assert.ok(buildExperimentRequest({ action: 'delayLink', target: 'link12', durationSeconds: 20, delayMs: 501 }).error);
  assert.ok(buildExperimentRequest({ action: 'cpuPressure', target: 'w2', durationSeconds: 20, percent: 81 }).error);
  assert.ok(buildExperimentRequest({ action: 'memoryPressure', target: 'w2', durationSeconds: 20, percent: 71 }).error);
  assert.ok(buildExperimentRequest({ action: 'trafficSpike', target: '', durationSeconds: 20, rate: 50 }).error);

  assert.equal(isExperimentInProgress(fixture.accepted), true);
  assert.equal(isExperimentInProgress({ ...fixture.accepted, state: 'restored' }), false);
  assert.equal(isExperimentInProgress({ ...fixture.accepted, state: 'failed' }), false);
});

test('triggers cluster refetch on worker.updated and worker.degraded events', () => {
  const dash = readFixture('dashboard.json');
  const state = createInitialState();
  const t0 = 4_000_000;

  applyClusterSnapshot(state, dash, t0);
  assert.equal(state.cursor, 40);

  const resUpdated = applyStreamEvent(
    state,
    { seq: 41, at: '2026-12-25T12:00:01Z', type: 'worker.updated', target: 'w1', runId: 'r1', experimentId: null },
    t0 + 1000,
  );
  assert.equal(resUpdated.action, 'refetch_cluster');
  assert.equal(state.cursor, 41);

  const resDegraded = applyStreamEvent(
    state,
    { seq: 42, at: '2026-12-25T12:00:02Z', type: 'worker.degraded', target: 'w2', runId: 'r1', experimentId: null },
    t0 + 2000,
  );
  assert.equal(resDegraded.action, 'refetch_cluster');
  assert.equal(state.cursor, 42);

  const timelineTypes = getSortedTimeline(state).map((e) => e.type);
  assert.deepEqual(timelineTypes, ['worker.updated', 'worker.degraded']);
});

import { shortId } from '../src/charts.js';

test('shortens long 26-character IDs and preserves full ID in tooltip', () => {
  const longReplica = 'rep-01jfa9b3k2m4n5p6q7r8s9';
  assert.equal(shortId('p1'), 'p1');
  const shortened = shortId(longReplica);
  assert.ok(shortened.length <= 12, `expected <= 12 chars, got ${shortened}`);
  assert.ok(shortened.includes('…'));

  const html = renderReplicaBreakdown([{ byReplica: { [longReplica]: 10 } }]);
  assert.match(html, new RegExp(`title="${longReplica}"`));
  assert.match(html, new RegExp(shortened));
});

test('summarizes latest experiment in a run and marks noReplicaAffected when restored without route changes', () => {
  const state = createInitialState();
  applyClusterSnapshot(state, { streamId: 's3', cursor: 10, at: '2026-12-25T12:00:30Z', workers: [], services: [] }, Date.now());
  applyRunHistory(state, {
    runId: 'run-01jfa9b3k2m4n5p6q7r8s9',
    state: 'running',
    samples: [
      // First experiment window (had errors)
      { seq: 1, elapsedMs: 1000, success: 8, errors: 2, timeouts: 0, throughput: 10, p50Ms: 12, p95Ms: 40, p99Ms: 500, skipped: 0, byReplica: { p2: 8, unknown: 2 }, firstSuccessAt: '2026-12-25T12:00:05.050Z', lastSuccessAt: '2026-12-25T12:00:05.950Z' },
      // Second experiment window (CPU pressure / empty worker -> zero errors)
      { seq: 2, elapsedMs: 1000, success: 10, errors: 0, timeouts: 0, throughput: 10, p50Ms: 15, p95Ms: 25, p99Ms: 30, skipped: 0, byReplica: { p2: 5, p3: 5 }, firstSuccessAt: '2026-12-25T12:00:20.040Z', lastSuccessAt: '2026-12-25T12:00:20.950Z' },
    ],
    timeline: [
      // First experiment
      { seq: 1, at: '2026-12-25T12:00:05.000Z', type: 'experiment.started', target: 'w1', runId: 'run-01jfa9b3k2m4n5p6q7r8s9', experimentId: 'e1', streamId: 's3' },
      { seq: 2, at: '2026-12-25T12:00:05.300Z', type: 'route.removed', target: 'p1', runId: 'run-01jfa9b3k2m4n5p6q7r8s9', experimentId: 'e1', streamId: 's3' },
      { seq: 3, at: '2026-12-25T12:00:08.000Z', type: 'route.added', target: 'p3', runId: 'run-01jfa9b3k2m4n5p6q7r8s9', experimentId: 'e1', streamId: 's3' },
      { seq: 4, at: '2026-12-25T12:00:10.000Z', type: 'experiment.restored', target: 'w1', runId: 'run-01jfa9b3k2m4n5p6q7r8s9', experimentId: 'e1', streamId: 's3' },
      // Second experiment in the same run (no replica affected)
      { seq: 5, at: '2026-12-25T12:00:20.000Z', type: 'experiment.started', target: 'w3', runId: 'run-01jfa9b3k2m4n5p6q7r8s9', experimentId: 'e2', streamId: 's3' },
      { seq: 6, at: '2026-12-25T12:00:25.000Z', type: 'experiment.restored', target: 'w3', runId: 'run-01jfa9b3k2m4n5p6q7r8s9', experimentId: 'e2', streamId: 's3' },
    ],
  });

  const rec = computeRecoverySummary(state);
  assert.equal(rec.fault.target, 'w3');
  assert.equal(rec.fullRecovery, null);
  assert.equal(rec.noReplicaAffected, true);
  assert.equal(rec.restored.deltaMs, 5000);
  assert.equal(rec.uninterrupted, true);
  assert.equal(rec.impact.errors, 0);
  assert.equal(rec.impact.peakP99Ms, 30);
});

import { quickExperiment } from '../src/experiments.js';
import { describe, recentSeconds, serverView } from '../src/story.js';

function liveState() {
  const state = createInitialState();
  const replica = (id) => ({ replicaId: id, state: 'running', ready: true });
  applyClusterSnapshot(state, {
    streamId: 's', cursor: 1, leader: 3, term: 5, quorum: true,
    workers: [['w1', 1, ['p1']], ['w2', 2, []], ['w3', 3, ['p3']]].map(([workerId, voterId, ids]) => (
      { workerId, voterId, health: 'ready', replicas: ids.map(replica) })),
    services: [{ id: 'tickets', desired: 2, running: 2, ready: 2 }],
  });
  return state;
}

test('one click builds a valid request with a target that matters', () => {
  const { snapshot } = liveState();
  const actions = ['stopWorker', 'stopLeader', 'isolateVoter', 'delayLink', 'cpuPressure', 'memoryPressure', 'trafficSpike'];
  const built = Object.fromEntries(actions.map((a) => [a, quickExperiment(a, snapshot, { runId: 'r1' })]));
  for (const a of actions) assert.equal(built[a].error, undefined, a);
  assert.equal(built.stopWorker.payload.target, 'w1');
  assert.equal(quickExperiment('stopWorker', snapshot, { target: 'w2' }).payload.target, 'w2');
  assert.equal(built.isolateVoter.payload.target, 1);
  assert.equal(built.delayLink.payload.target, 'link13');
  assert.equal(built.trafficSpike.payload.target, 'r1');
  assert.ok(quickExperiment('trafficSpike', snapshot, {}).error);
});

test('tells the story of a power cut from start to repair', () => {
  const state = liveState();
  assert.equal(describe(state).title, 'Everything works');
  const at = (s) => `2026-12-25T12:00:${String(s).padStart(4, '0')}Z`;
  const event = (seq, s, type, target) => ({ seq, at: at(s), type, target });
  const sample = (seq, success, errors) => ({ seq, success, errors, timeouts: 0, lastSuccessAt: at(`0${seq}.9`) });
  state.activeExperiment = { experimentId: 'e', action: 'stopWorker', target: 'w1', state: 'active' };
  state.lastExperiment = state.activeExperiment;
  applyRunHistory(state, { runId: 'r', state: 'running', samples: [sample(1, 20, 0), sample(2, 17, 3)], timeline: [event(2, '02.0', 'experiment.started', 'w1'), event(3, '02.8', 'route.removed', 'p1')] });
  const w1 = state.snapshot.workers[0];
  assert.deepEqual([serverView(w1, state).power, serverView(w1, state).app], ['off', 'none']);
  assert.equal(describe(state).title, 'Server 1 lost power');
  assert.equal(describe(state).text, 'Traffic moved away after 0.8 s. A new copy is on its way. 3 of 20 requests failed.');
  assert.deepEqual(recentSeconds(state), [{ ok: 20, failed: 0, fault: false }, { ok: 17, failed: 3, fault: true }]);

  applyRunHistory(state, { runId: 'r', state: 'running', timeline: [event(4, '10.3', 'route.added', 'p2'), event(5, '34.0', 'experiment.restored', 'w1')] });
  state.activeExperiment = null;
  assert.deepEqual(describe(state), { tone: 'ok', title: 'Everything is back', text: 'Traffic moved away after 0.8 s. A new copy took over after 8.3 s. 3 of 20 requests failed.' });
  state.stale = true;
  assert.equal(describe(state).tone, 'lost');
});
