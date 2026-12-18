#!/usr/bin/env node

import { existsSync, watch as watchDirectory, type FSWatcher } from 'fs';
import { appendFile, mkdir, open, readFile, readdir, rename, rm, stat, unlink, writeFile, type FileHandle } from 'fs/promises';
import { spawn, type ChildProcess } from 'child_process';
import { dirname, join, resolve } from 'path';
import { StringDecoder } from 'string_decoder';
import { spawnPlatformCommandSync } from '../utils/platform-command.js';
import { drainPendingTeamDispatch } from './notify-hook/team-dispatch.js';
import {
  maybeAutoNudge,
  isDeepInterviewInputLockActive,
  isDeepInterviewStateActive,
  loadAutoNudgeConfig,
  normalizeAutoNudgeSignatureText,
  resolveAutoNudgeSignature,
} from './notify-hook/auto-nudge.js';
import {
  readScopedJsonIfExists,
} from './notify-hook/state-io.js';
import {
  checkWorkerPanesAlive,
  isLeaderStale,
  maybeNudgeTeamLeader,
  resolveLeaderStalenessThresholdMs,
} from './notify-hook/team-leader-nudge.js';
import { DEFAULT_MARKER, isPaneRunningShell } from './tmux-hook-engine.js';
import { isTerminalPhase } from './notify-hook/utils.js';
import { isSessionStale, isSessionStateAuthoritativeForCwd, readSessionState } from '../hooks/session.js';
import {
  DEFAULT_SUBAGENT_ACTIVE_WINDOW_MS,
  readSubagentSessionSummary,
} from '../subagents/tracker.js';
import { listNotifyCanonicalActiveTeams } from './notify-hook/active-team.js';
import { codexHome, sameFilePath } from '../utils/paths.js';
import { getBaseStateDir, validateSessionId } from '../mcp/state-paths.js';
import { TEAM_NAME_SAFE_PATTERN } from '../team/contracts.js';
import { shouldContinueRun } from '../runtime/run-loop.js';
import { deliverNotifyFallback, compactNotifyFallbackDeliveries, NOTIFY_FALLBACK_LEASE_MS } from './notify-fallback-delivery.js';
import { ASYNC_QUESTION_TOOL, observeQueuedQuestion, QUEUED_QUESTION_NOTIFY_TYPE, type PendingQueuedQuestions } from './notify-hook/queued-question.js';
import { OMX_RALPH_PANE_OWNER_OPTION } from '../state/mode-state-context.js';
import { readProcessStartIdentity } from '../state/process-identity.js';
import {
  publishWatcherPidFile,
  removeWatcherPidFileIfUnchanged,
  watcherProcessMatches,
  type WatcherPidRecord,
} from '../state/watcher-pid.js';

function argValue(name: string, fallback = ''): string {
  const idx = process.argv.indexOf(name);
  if (idx < 0 || idx + 1 >= process.argv.length) return fallback;
  return process.argv[idx + 1];
}

function asNumber(value: string | number | undefined, fallback: number): number {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : fallback;
}

function safeString(v: unknown): string {
  return typeof v === 'string' ? v : '';
}

function normalizeValidSessionId(value: unknown): string {
  const trimmed = safeString(value).trim();
  if (!trimmed) return '';
  try {
    return validateSessionId(trimmed) ?? '';
  } catch {
    return '';
  }
}

function normalizeValidTeamName(value: unknown): string {
  const trimmed = safeString(value).trim();
  return TEAM_NAME_SAFE_PATTERN.test(trimmed) ? trimmed : '';
}

function parsePositivePid(value: unknown): number | null {
  if (typeof value === 'number') return Number.isSafeInteger(value) && value > 0 ? value : null;
  if (typeof value !== 'string') return null;
  const trimmed = value.trim();
  if (!/^[1-9][0-9]*$/.test(trimmed)) return null;
  const pid = Number(trimmed);
  return Number.isSafeInteger(pid) && pid > 0 ? pid : null;
}

function parseIsoMillis(value: string | null | undefined): number | null {
  const parsed = Date.parse(safeString(value).trim());
  return Number.isFinite(parsed) ? parsed : null;
}

function isPidAlive(pid: number): boolean {
  if (!Number.isFinite(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return error !== null && typeof error === 'object' && (error as NodeJS.ErrnoException).code === 'EPERM';
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

let atomicJsonWriteCounter = 0;

async function writeJsonObjectAtomically(path: string, value: unknown): Promise<void> {
  const tempPath = `${path}.${process.pid}.${Date.now()}.${++atomicJsonWriteCounter}.tmp`;
  try {
    await writeFile(tempPath, JSON.stringify(value, null, 2));
    await rename(tempPath, path);
  } catch (error) {
    await rm(tempPath, { force: true }).catch(() => {});
    throw error;
  }
}

async function waitForPidExit(pid: number, timeoutMs = 3000, stepMs = 50): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (!isPidAlive(pid)) return true;
    await sleep(stepMs);
  }
  return !isPidAlive(pid);
}

const cwd = resolve(argValue('--cwd', process.cwd()));
const notifyScript = resolve(argValue('--notify-script', join(cwd, 'dist', 'scripts', 'notify-hook.js')));
const runOnce = process.argv.includes('--once');
const authorityOnly = process.argv.includes('--authority-only');
// Keep fallback control-plane ticks comfortably below the default dispatch
// ack budget so leaderless team dispatch + stale-alert recovery do not feel
// laggy between native notify-hook turns.
const pollMs = Math.max(50, asNumber(argValue('--poll-ms', '250'), 250));
const idleMaxPollMs = Math.max(
  pollMs,
  asNumber(argValue('--idle-max-poll-ms', process.env.OMX_NOTIFY_FALLBACK_IDLE_MAX_POLL_MS || '1000'), 1000),
);
// Directory events are primary; this repairs missed events and date-directory changes.
const rolloutDiscoveryIntervalMs = Math.max(
  pollMs,
  asNumber(argValue('--discovery-interval-ms', '60000'), 60_000),
);
const rolloutDiscoveryNamedEventCooldownMs = 250;
const rolloutDiscoveryFilenameLessEventCooldownMs = 5_000;
const trackedFileFilenameLessEventCooldownMs = 1_000;
// File events are also primary; this catches changes if the OS watcher drops one.
const trackedFileReconcileIntervalMs = 30_000;
const rolloutWatcherRetryIntervalMs = 5_000;
const rolloutBindingCheckIntervalMs = 1_000;
const maxResumedRolloutBackfillBytes = 1024 * 1024;
const parentPid = Math.trunc(asNumber(argValue('--parent-pid', String(process.ppid || 0)), process.ppid || 0));
const startedAt = Date.now();
const fileWindowMs = runOnce ? 15000 : 30000;
// One-shot flushes keep a bounded delivery window; persistent watches are
// governed by their launcher's lifetime, not by a deadline set at startup.
const onceDeadlineAtMs = runOnce ? startedAt + NOTIFY_FALLBACK_LEASE_MS : undefined;
const parentIdentityCheckIntervalMs = 60_000;
const parentIdentityRetryIntervalMs = 1_000;
const isDirectParent = parentPid === process.ppid;
let parentStartIdentity = argValue('--parent-start-identity') || null;
let nextParentIdentityCheckAtMs = 0;

const runtimeRoot = resolve(process.env.OMX_ROOT || process.env.OMX_STATE_ROOT || cwd);
const omxDir = join(runtimeRoot, '.omx');
const logsDir = join(omxDir, 'logs');
const stateDir = getBaseStateDir(cwd);
const watcherStateDir = stateDir;
const statePath = join(watcherStateDir, 'notify-fallback-state.json');
const pidFilePath = resolve(argValue('--pid-file', join(watcherStateDir, 'notify-fallback.pid')));
const launcherManagedPidFile = process.argv.includes('--launcher-managed-pid-file');
const launcherLineageToken = argValue('--launcher-lineage-token');
let standalonePidRecord: string | undefined;
const logPath = join(logsDir, `notify-fallback-${new Date().toISOString().split('T')[0]}.jsonl`);
const logRotatePath = `${logPath}.1`;
const logLockPath = `${logPath}.lock`;
const defaultMaxLogBytes = 10 * 1024 * 1024;
const maxLogBytes = Math.max(
  0,
  asNumber(argValue('--log-max-bytes', process.env.OMX_NOTIFY_FALLBACK_LOG_MAX_BYTES || String(defaultMaxLogBytes)), defaultMaxLogBytes),
);
const ralphSteerTimestampPath = join(stateDir, 'ralph-last-steer-at');
const ralphSteerLockPath = join(stateDir, 'ralph-continue-steer.lock');
const watcherOwnerToken = `${process.pid}-${startedAt}-${Math.random().toString(36).slice(2, 10)}`;
const RALPH_CONTINUE_TEXT = 'Ralph loop active continue';
const RALPH_CONTINUE_CADENCE_MS = 60_000;
const RALPH_STEER_LOCK_STALE_MS = 30_000;
const RALPH_TERMINAL_PHASES = new Set(['blocked_on_user', 'complete', 'failed', 'cancelled']);
const RALPH_STARTING_PHASE_TIMEOUT_MS = RALPH_CONTINUE_CADENCE_MS * 2;
const QUIET_ONCE_EVENT_TYPES = new Set(['watcher_start', 'watcher_once_complete']);

interface WatcherFileMeta {
  threadId: string;
  fileIdentity: string;
  offset: number;
  partial: string;
  decoder: StringDecoder;
  pendingQuestions?: PendingQueuedQuestions;
}

interface RalphContinueSteerState {
  enabled: boolean;
  cadence_ms: number;
  message: string;
  active: boolean;
  last_state_check_at: string | null;
  last_sent_at: string;
  cooldown_anchor_at: string;
  last_reason: string;
  last_error: string | null;
  state_path: string;
  pane_id: string;
  pane_current_command: string;
  pane_start_command: string;
  current_phase: string;
  subagent_session_id: string;
  active_subagent_thread_ids: string[];
  shared_timestamp_path: string;
  shared_last_sent_at: string;
  singleton_lock_path: string;
}

interface PidFileRecord extends WatcherPidRecord {
  parent_pid?: number;
  cwd?: string;
  owner_token?: string;
}

interface RalphSteerLockRecord {
  pid: number;
  acquired_at: string;
}

interface DispatchDrainState {
  leader_only: boolean;
  last_tick_at: string | null;
  last_result: unknown;
  last_error: string | null;
}

interface LeaderNudgeState {
  enabled: boolean;
  leader_only: boolean;
  stale_threshold_ms: number | null;
  precomputed_leader_stale: boolean | null;
  last_tick_at: string | null;
  last_error: string | null;
}

interface ParentGuardState {
  reason: string;
  state_path: string;
  current_phase: string;
  team_name?: string;
  pane_count?: number;
}

interface AuthorityBackoffState {
  active: boolean;
  reason: string;
  primary_pid: number | null;
  primary_last_tick_at: string;
  freshness_ms: number | null;
  threshold_ms: number | null;
}

interface ActiveTeamResult {
  active: boolean;
  reason: string;
  path: string;
  state: Record<string, unknown> | null;
  team_name: string;
  pane_count: number;
}

interface FallbackAutoNudgeState {
  enabled: boolean;
  stall_ms: number;
  last_tick_at: string | null;
  last_turn_at: string;
  last_turn_count: number | null;
  last_message: string;
  last_reason: string;
  last_error: string | null;
  last_nudged_signature: string;
  last_nudged_at: string;
}

interface AdaptivePollState {
  enabled: boolean;
  base_ms: number;
  max_ms: number;
  current_ms: number;
  idle_streak: number;
  last_tick_at: string | null;
  last_activity_at: string | null;
  last_activity_reason: string;
}

interface CycleActivitySummary {
  active: boolean;
  reason: string;
}

const fileState = new Map<string, WatcherFileMeta>();
const seenTurnKeys = new Set<string>();
let rolloutDiscoveryScanCount = 0;
let lastRolloutDiscoveryAt: string | null = null;
let lastRolloutDiscoveryAtMs = 0;
let rolloutDiscoveryPending = true;
let rolloutDiscoveryPendingAtMs = 0;
let boundNativeThreadId = '';
let boundRolloutPath: string | null = null;
let nextRolloutBindingCheckAtMs = 0;
let nextBoundRolloutLookupAtMs = 0;
let includeRecentRolloutEventsOnNextDiscovery = false;
let lastTrackedFileReconcileAtMs = startedAt;
let trackedFileCheckCount = 0;
let rolloutDirectoryFilenameLessEventCount = 0;
let lastFilenameLessFileCheckAtMs = 0;
const dirtyTrackedFiles = new Set<string>();
const knownRolloutPaths = new Set<string>();
const newRolloutPaths = new Set<string>();
const filenameLessDirtyDirectories = new Set<string>();
const rolloutDirectoryWatchers = new Map<string, FSWatcher>();
const rolloutDirectoryWatchErrors = new Map<string, string>();
let rolloutDirectoryWatcherRetryAtMs = 0;
let stopping = false;
let shutdownPromise: Promise<void> | null = null;
let activeNotifyHookChild: ChildProcess | null = null;
let activeNotifyHookClose: Promise<{ status: number | null; signal: string | null }> | null = null;
let activeNotifyHookTermination: Promise<boolean> | null = null;
let activeDeliveryPromise: Promise<unknown> | null = null;
async function terminateActiveNotifyHookChild(): Promise<boolean> {
  if (activeNotifyHookTermination) return activeNotifyHookTermination;
  const child = activeNotifyHookChild;
  const close = activeNotifyHookClose;
  if (!child || !close) return true;
  activeNotifyHookTermination = (async () => {
    child.kill('SIGTERM');
    const termResult = await Promise.race([close.then(() => true), sleep(1_000).then(() => false)]);
    if (termResult) return true;
    child.kill('SIGKILL');
    return Promise.race([close.then(() => true), sleep(2_000).then(() => false)]);
  })();
  try {
    return await activeNotifyHookTermination;
  } finally {
    activeNotifyHookTermination = null;
  }
}
const dispatchTickMax = Math.max(1, asNumber(argValue('--dispatch-max-per-tick', '5'), 5));
let dispatchDrainRuns = 0;
let lastDispatchDrain: DispatchDrainState = {
  leader_only: safeString(process.env.OMX_TEAM_WORKER || '').trim() === '',
  last_tick_at: null,
  last_result: null,
  last_error: null,
};
let leaderNudgeRuns = 0;
let lastLeaderNudge: LeaderNudgeState = {
  enabled: true,
  leader_only: safeString(process.env.OMX_TEAM_WORKER || '').trim() === '',
  stale_threshold_ms: null,
  precomputed_leader_stale: null,
  last_tick_at: null,
  last_error: null,
};
let lastRalphContinueSteer: RalphContinueSteerState = {
  enabled: true,
  cadence_ms: RALPH_CONTINUE_CADENCE_MS,
  message: RALPH_CONTINUE_TEXT,
  active: false,
  last_state_check_at: null,
  last_sent_at: '',
  cooldown_anchor_at: '',
  last_reason: 'init',
  last_error: null,
  state_path: '',
  pane_id: '',
  pane_current_command: '',
  pane_start_command: '',
  current_phase: '',
  subagent_session_id: '',
  active_subagent_thread_ids: [],
  shared_timestamp_path: ralphSteerTimestampPath,
  shared_last_sent_at: '',
  singleton_lock_path: ralphSteerLockPath,
};
let lastParentGuard: ParentGuardState = {
  reason: '',
  state_path: '',
  current_phase: '',
};
let lastAuthorityBackoff: AuthorityBackoffState = {
  active: false,
  reason: '',
  primary_pid: null,
  primary_last_tick_at: '',
  freshness_ms: null,
  threshold_ms: null,
};
const AUTO_NUDGE_STALL_MS = Math.max(
  pollMs,
  asNumber(process.env.OMX_NOTIFY_FALLBACK_AUTO_NUDGE_STALL_MS || '5000', 5000),
);
// A declined turn is re-checked after this long: pane readiness and nudge TTL are transient.
const AUTO_NUDGE_TURN_RECHECK_MS = 60_000;
let evaluatedAutoNudgeTurn: { key: string; reason: string; at: number } | null = null;
let lastFallbackAutoNudge: FallbackAutoNudgeState = {
  enabled: true,
  stall_ms: AUTO_NUDGE_STALL_MS,
  last_tick_at: null,
  last_turn_at: '',
  last_turn_count: null,
  last_message: '',
  last_reason: 'init',
  last_error: null,
  last_nudged_signature: '',
  last_nudged_at: '',
};
let adaptivePollState: AdaptivePollState = {
  enabled: true,
  base_ms: pollMs,
  max_ms: idleMaxPollMs,
  current_ms: pollMs,
  idle_streak: 0,
  last_tick_at: null,
  last_activity_at: null,
  last_activity_reason: 'init',
};

function shouldSuppressEventLog(event: Record<string, unknown>): boolean {
  const eventType = safeString(event.type).trim();
  return runOnce && QUIET_ONCE_EVENT_TYPES.has(eventType);
}

async function acquireLogLock(timeoutMs = 1000): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      await mkdir(logLockPath, { recursive: false });
      return true;
    } catch (error) {
      if ((error as NodeJS.ErrnoException | null)?.code !== 'EEXIST') return false;
      const lockStat = await stat(logLockPath).catch(() => null);
      if (lockStat && Date.now() - lockStat.mtimeMs > 5000) {
        await rm(logLockPath, { recursive: true, force: true }).catch(() => {});
        continue;
      }
      await sleep(10);
    }
  }
  return false;
}

async function releaseLogLock(): Promise<void> {
  await rm(logLockPath, { recursive: true, force: true }).catch(() => {});
}

async function rotateLogIfNeeded(nextEntryBytes: number): Promise<void> {
  if (maxLogBytes <= 0) return;
  const currentStat = await stat(logPath).catch(() => null);
  if (!currentStat || currentStat.size + nextEntryBytes <= maxLogBytes) return;
  await unlink(logRotatePath).catch(() => {});
  await rename(logPath, logRotatePath).catch(() => {});
}

async function eventLog(event: Record<string, unknown>): Promise<void> {
  if (shouldSuppressEventLog(event)) return;
  const line = `${JSON.stringify({ timestamp: new Date().toISOString(), ...event })}\n`;
  await mkdir(dirname(logPath), { recursive: true }).catch(() => {});
  const locked = await acquireLogLock();
  if (!locked) return;
  try {
    await rotateLogIfNeeded(Buffer.byteLength(line));
    await appendFile(logPath, line);
  } catch {
    // best effort only
  } finally {
    await releaseLogLock();
  }
}

function shouldLogLeaderNudgeTick(reason: string): boolean {
  return reason === 'leader_nudge_checked' || reason === 'leader_nudge_failed';
}

function nextIdlePollMs(currentMs: number): number {
  return Math.min(idleMaxPollMs, Math.max(pollMs, currentMs * 2));
}

function updateAdaptivePollState(summary: CycleActivitySummary): number {
  const nowIso = new Date().toISOString();
  if (summary.active) {
    adaptivePollState = {
      ...adaptivePollState,
      enabled: true,
      base_ms: pollMs,
      max_ms: idleMaxPollMs,
      current_ms: pollMs,
      idle_streak: 0,
      last_tick_at: nowIso,
      last_activity_at: nowIso,
      last_activity_reason: summary.reason,
    };
    return adaptivePollState.current_ms;
  }

  const nextMs = nextIdlePollMs(adaptivePollState.current_ms);
  adaptivePollState = {
    ...adaptivePollState,
    enabled: true,
    base_ms: pollMs,
    max_ms: idleMaxPollMs,
    current_ms: nextMs,
    idle_streak: adaptivePollState.idle_streak + 1,
    last_tick_at: nowIso,
    last_activity_reason: summary.reason,
  };
  return adaptivePollState.current_ms;
}

function shouldLogDispatchDrainTick(result: unknown): boolean {
  if (!result || typeof result !== 'object') return false;
  const record = result as Record<string, unknown>;
  const processed = asNumber(record.processed as string | number | undefined, 0);
  const skipped = asNumber(record.skipped as string | number | undefined, 0);
  const failed = asNumber(record.failed as string | number | undefined, 0);
  if (processed > 0 || skipped > 0 || failed > 0) return true;
  const reason = safeString(record.reason).trim();
  return reason !== '' && reason !== 'worker_context';
}

function normalizeRalphContinueSteerState(raw: Record<string, unknown> | null | undefined): RalphContinueSteerState {
  if (!raw || typeof raw !== 'object') return { ...lastRalphContinueSteer };
  return {
    enabled: raw.enabled !== false,
    cadence_ms: Number.isFinite(raw.cadence_ms) && (raw.cadence_ms as number) > 0 ? raw.cadence_ms as number : RALPH_CONTINUE_CADENCE_MS,
    message: safeString(raw.message) || RALPH_CONTINUE_TEXT,
    active: raw.active === true,
    last_state_check_at: safeString(raw.last_state_check_at) || null,
    last_sent_at: safeString(raw.last_sent_at),
    cooldown_anchor_at: safeString(raw.cooldown_anchor_at),
    last_reason: safeString(raw.last_reason) || 'init',
    last_error: safeString(raw.last_error) || null,
    state_path: safeString(raw.state_path),
    pane_id: safeString(raw.pane_id),
    pane_current_command: safeString(raw.pane_current_command),
    pane_start_command: safeString(raw.pane_start_command),
    current_phase: safeString(raw.current_phase),
    subagent_session_id: safeString(raw.subagent_session_id),
    active_subagent_thread_ids: Array.isArray(raw.active_subagent_thread_ids)
      ? raw.active_subagent_thread_ids.map((value) => safeString(value).trim()).filter(Boolean)
      : [],
    shared_timestamp_path: safeString(raw.shared_timestamp_path) || ralphSteerTimestampPath,
    shared_last_sent_at: safeString(raw.shared_last_sent_at),
    singleton_lock_path: safeString(raw.singleton_lock_path) || ralphSteerLockPath,
  };
}

function hasRalphTerminalState(raw: Record<string, unknown> | null | undefined): boolean {
  if (!raw || typeof raw !== 'object') return true;
  if (raw.active !== true) return true;
  if (!shouldContinueRun(raw)) return true;
  const phase = safeString(raw.current_phase).trim().toLowerCase();
  if (phase && RALPH_TERMINAL_PHASES.has(phase)) return true;
  if (isStaleRalphStartingPhase(raw)) return true;
  if (safeString(raw.completed_at).trim()) return true;
  return false;
}

function isStaleRalphStartingPhase(raw: Record<string, unknown>): boolean {
  const phase = safeString(raw.current_phase).trim().toLowerCase();
  if (phase !== 'starting') return false;
  const reference = parseIsoMillis(safeString(raw.last_turn_at)) ?? parseIsoMillis(safeString(raw.started_at));
  if (reference === null) return false;
  return Date.now() - reference > RALPH_STARTING_PHASE_TIMEOUT_MS;
}

async function loadPersistedWatcherState(): Promise<void> {
  const persisted = await readFile(statePath, 'utf-8')
    .then((content) => JSON.parse(content) as Record<string, unknown>)
    .catch(() => null);
  lastRalphContinueSteer = normalizeRalphContinueSteerState(persisted?.ralph_continue_steer as Record<string, unknown> | null | undefined);
  const persistedAutoNudge = persisted?.fallback_auto_nudge as Record<string, unknown> | null | undefined;
  if (persistedAutoNudge && typeof persistedAutoNudge === 'object') {
    lastFallbackAutoNudge = {
      enabled: persistedAutoNudge.enabled !== false,
      stall_ms: Number.isFinite(persistedAutoNudge.stall_ms) && (persistedAutoNudge.stall_ms as number) > 0
        ? persistedAutoNudge.stall_ms as number
        : AUTO_NUDGE_STALL_MS,
      last_tick_at: safeString(persistedAutoNudge.last_tick_at) || null,
      last_turn_at: safeString(persistedAutoNudge.last_turn_at),
      last_turn_count: Number.isFinite(persistedAutoNudge.last_turn_count) ? persistedAutoNudge.last_turn_count as number : null,
      last_message: safeString(persistedAutoNudge.last_message),
      last_reason: safeString(persistedAutoNudge.last_reason) || 'init',
      last_error: safeString(persistedAutoNudge.last_error) || null,
      last_nudged_signature: safeString(persistedAutoNudge.last_nudged_signature),
      last_nudged_at: safeString(persistedAutoNudge.last_nudged_at),
    };
  }
  const persistedAdaptivePoll = persisted?.adaptive_poll as Record<string, unknown> | null | undefined;
  if (persistedAdaptivePoll && typeof persistedAdaptivePoll === 'object') {
    adaptivePollState = {
      enabled: persistedAdaptivePoll.enabled !== false,
      base_ms: pollMs,
      max_ms: idleMaxPollMs,
      current_ms: Math.min(idleMaxPollMs, Math.max(pollMs, asNumber(persistedAdaptivePoll.current_ms as string | number | undefined, pollMs))),
      idle_streak: Math.max(0, Math.trunc(asNumber(persistedAdaptivePoll.idle_streak as string | number | undefined, 0))),
      last_tick_at: safeString(persistedAdaptivePoll.last_tick_at) || null,
      last_activity_at: safeString(persistedAdaptivePoll.last_activity_at) || null,
      last_activity_reason: safeString(persistedAdaptivePoll.last_activity_reason) || 'init',
    };
  }
}

interface ActiveModeResult {
  active: boolean;
  reason: string;
  path: string;
  state: Record<string, unknown> | null;
}

async function resolveActiveModeState(mode: string): Promise<ActiveModeResult> {
  const candidateDirs: string[] = [];
  let currentSessionId = '';
  let currentSessionIsLive = false;
  const session = await readSessionState(cwd);
  if (session?.session_id) {
    if (isSessionStateAuthoritativeForCwd(session, cwd)) {
      currentSessionId = normalizeValidSessionId(session.session_id);
      currentSessionIsLive = currentSessionId !== '' && !isSessionStale(session);
    }
    if (currentSessionId && currentSessionIsLive) {
      candidateDirs.push(join(stateDir, 'sessions', currentSessionId));
    }
  }
  if (!candidateDirs.includes(stateDir)) candidateDirs.push(stateDir);

  for (const dir of candidateDirs) {
    if (mode === 'ralph' && dir === stateDir && currentSessionId) {
      return {
        active: false,
        reason: currentSessionIsLive ? 'blocked_by_current_session' : 'stale_current_session',
        path: '',
        state: null,
      };
    }

    const path = join(dir, `${mode}-state.json`);
    if (!existsSync(path)) continue;
    const parsed = await readFile(path, 'utf-8')
      .then((content) => JSON.parse(content) as Record<string, unknown>)
      .catch(() => null);
    if (!parsed || typeof parsed !== 'object') continue;
    if (mode === 'ralph' && dir !== stateDir && isStaleRalphStartingPhase(parsed)) {
      return {
        active: false,
        reason: 'starting_stale',
        path,
        state: parsed,
      };
    }
    if (hasRalphTerminalState(parsed)) {
      return {
        active: false,
        reason: 'terminal',
        path,
        state: parsed,
      };
    }
    return {
      active: true,
      reason: 'active',
      path,
      state: parsed,
    };
  }

  return {
    active: false,
    reason: 'cleared',
    path: '',
    state: null,
  };
}

async function resolveActiveRalphState(): Promise<ActiveModeResult> {
  return resolveActiveModeState('ralph');
}

async function resolveActiveTeamState(): Promise<ActiveTeamResult> {
  const candidateDirs: string[] = [];
  let currentSessionId = '';
  let currentSessionIsLive = false;
  const session = await readSessionState(cwd);
  if (session?.session_id) {
    currentSessionId = normalizeValidSessionId(session.session_id);
    currentSessionIsLive = currentSessionId !== '' && !isSessionStale(session);
    if (currentSessionId && currentSessionIsLive) {
      candidateDirs.push(join(stateDir, 'sessions', currentSessionId));
    }
  }
  if (!candidateDirs.includes(stateDir)) candidateDirs.push(stateDir);

  for (const dir of candidateDirs) {
    if (dir === stateDir && currentSessionId) {
      continue;
    }

    const path = join(dir, 'team-state.json');
    if (!existsSync(path)) continue;
    const parsed = await readFile(path, 'utf-8')
      .then((content) => JSON.parse(content) as Record<string, unknown>)
      .catch(() => null);
    if (!parsed || typeof parsed !== 'object' || parsed.active !== true) continue;

    const teamName = normalizeValidTeamName(parsed.team_name);
    if (!teamName) continue;

    const teamConfigDir = join(stateDir, 'team', teamName);
    const phasePath = join(teamConfigDir, 'phase.json');
    const phaseState = existsSync(phasePath)
      ? await readFile(phasePath, 'utf-8')
        .then((content) => JSON.parse(content) as Record<string, unknown>)
        .catch(() => null)
      : null;
    const phase = safeString(phaseState?.current_phase).trim();
    if (phase && isTerminalPhase(phase)) continue;

    const manifestPath = join(teamConfigDir, 'manifest.v2.json');
    const configPath = join(teamConfigDir, 'config.json');
    const teamConfigPath = existsSync(manifestPath) ? manifestPath : configPath;
    const teamConfig = existsSync(teamConfigPath)
      ? await readFile(teamConfigPath, 'utf-8')
        .then((content) => JSON.parse(content) as Record<string, unknown>)
        .catch(() => null)
      : null;
    const tmuxSession = safeString(teamConfig?.tmux_session).trim();
    if (!tmuxSession) continue;

    const workers = Array.isArray(teamConfig?.workers) ? teamConfig.workers as Array<Record<string, unknown>> : [];
    const workerPaneIds: string[] = workers
      .map((worker) => safeString(worker?.pane_id).trim())
      .filter(Boolean);
    const paneStatus = await checkWorkerPanesAlive(tmuxSession, workerPaneIds as any);
    if (!paneStatus.alive) continue;

    return {
      active: true,
      reason: 'active',
      path,
      state: parsed,
      team_name: teamName,
      pane_count: paneStatus.paneCount,
    };
  }

  const canonicalFallbackTeams = await listNotifyCanonicalActiveTeams(cwd, currentSessionId).catch(() => []);
  for (const team of canonicalFallbackTeams) {
    const teamName = normalizeValidTeamName(team.teamName);
    if (!teamName) continue;
    const teamConfigDir = join(stateDir, 'team', teamName);
    const manifestPath = join(teamConfigDir, 'manifest.v2.json');
    const configPath = join(teamConfigDir, 'config.json');
    const teamConfigPath = existsSync(manifestPath) ? manifestPath : configPath;
    const teamConfig = existsSync(teamConfigPath)
      ? await readFile(teamConfigPath, 'utf-8')
        .then((content) => JSON.parse(content) as Record<string, unknown>)
        .catch(() => null)
      : null;
    const tmuxSession = safeString(teamConfig?.tmux_session).trim();
    if (!tmuxSession) continue;

    const workers = Array.isArray(teamConfig?.workers) ? teamConfig.workers as Array<Record<string, unknown>> : [];
    const workerPaneIds: string[] = workers
      .map((worker) => safeString(worker?.pane_id).trim())
      .filter(Boolean);
    const paneStatus = await checkWorkerPanesAlive(tmuxSession, workerPaneIds as any);
    if (!paneStatus.alive) continue;

    return {
      active: true,
      reason: team.source,
      path: team.path,
      state: {
        active: true,
        team_name: teamName,
        current_phase: team.phase,
      },
      team_name: teamName,
      pane_count: paneStatus.paneCount,
    };
  }

  if (currentSessionId) {
    return {
      active: false,
      reason: currentSessionIsLive ? 'blocked_by_current_session' : 'stale_current_session',
      path: '',
      state: null,
      team_name: '',
      pane_count: 0,
    };
  }

  return {
    active: false,
    reason: 'cleared',
    path: '',
    state: null,
    team_name: '',
    pane_count: 0,
  };
}

interface RalphContinuePaneBinding {
  paneId: string;
  panePid: number;
  sessionName: string;
  sessionId: string;
  windowId: string;
  paneOwnerId: string;
  paneCurrentCommand: string;
  paneStartCommand: string;
}

function isSafeRalphAuthorityValue(value: string): boolean {
  return /^[A-Za-z0-9_./:+@%=-]+(?: [A-Za-z0-9_./:+@%=-]+)*$/.test(value);
}

function parseRalphContinuePaneBinding(state: Record<string, unknown> | null): RalphContinuePaneBinding | null {
  const paneId = safeString(state?.tmux_pane_id).trim();
  const panePid = parsePositivePid(state?.tmux_pane_pid);
  const sessionName = safeString(state?.tmux_session_name).trim();
  const sessionId = safeString(state?.tmux_session_id).trim();
  const windowId = safeString(state?.tmux_window_id).trim();
  const paneOwnerId = safeString(state?.tmux_pane_owner_id).trim();
  const paneCurrentCommand = safeString(state?.tmux_pane_current_command).trim();
  const paneStartCommand = safeString(state?.tmux_pane_start_command).trim();
  if (!/^%[0-9]+$/.test(paneId) || panePid === null || !sessionName || !/^\$[0-9]+$/.test(sessionId)
    || !/^@[0-9]+$/.test(windowId) || !paneOwnerId) return null;
  if (!isSafeRalphAuthorityValue(sessionName) || !isSafeRalphAuthorityValue(paneOwnerId)
    || !isSafeRalphAuthorityValue(paneCurrentCommand) || !isSafeRalphAuthorityValue(paneStartCommand)
    || isPaneRunningShell(paneCurrentCommand)) return null;
  if (paneOwnerId.startsWith('team:')) return null;
  return { paneId, panePid, sessionName, sessionId, windowId, paneOwnerId, paneCurrentCommand, paneStartCommand };
}

function ralphInputAuthorityCondition(binding: RalphContinuePaneBinding): string {
  return `#{&&:#{==:#{pane_id},${binding.paneId}},#{&&:#{==:#{pane_dead},0},#{&&:#{==:#{pane_pid},${binding.panePid}},#{&&:#{==:#{session_name},${binding.sessionName}},#{&&:#{==:#{session_id},${binding.sessionId}},#{&&:#{==:#{window_id},${binding.windowId}},#{&&:#{==:#{${OMX_RALPH_PANE_OWNER_OPTION}},${binding.paneOwnerId}},#{&&:#{==:#{pane_current_command},${binding.paneCurrentCommand}},#{==:#{pane_start_command},${binding.paneStartCommand}}}}}}}}}`;
}

async function emitRalphContinueSteer(binding: RalphContinuePaneBinding, message: string): Promise<void> {
  const markedText = `${message} ${DEFAULT_MARKER}`;
  const sendKeys = (args: string[], failure: string): void => {
    const receipt = `__omx_ralph_input_${Math.random().toString(36).slice(2)}__`;
    const success = `${args.map((arg) => `'${arg.replace(/'/g, "'\\\"'\\\"'")}'`).join(' ')} \\; display-message -p ${receipt}`;
    const denied = 'display-message -p __omx_ralph_input_denied__';
    const { result } = spawnPlatformCommandSync(
      'tmux',
      ['if-shell', '-F', '-t', binding.paneId, ralphInputAuthorityCondition(binding), success, denied],
      { encoding: 'utf-8' },
    );
    if (result.error) throw new Error(result.error.message);
    if (result.status !== 0 || safeString(result.stdout).trim() !== receipt) {
      throw new Error((result.stderr || result.stdout || '').trim() || failure);
    }
  };
  sendKeys(['send-keys', '-t', binding.paneId, '-l', markedText], 'tmux send-keys failed');
  await sleep(100);
  sendKeys(['send-keys', '-t', binding.paneId, 'C-m'], 'tmux send-keys C-m failed');
  await sleep(100);
  sendKeys(['send-keys', '-t', binding.paneId, 'C-m'], 'tmux send-keys C-m failed');
}

async function readRalphSteerTimestamp(): Promise<string> {
  return readFile(ralphSteerTimestampPath, 'utf-8')
    .then((content) => safeString(content).trim())
    .catch(() => '');
}

async function writeRalphSteerTimestamp(nowIso: string): Promise<void> {
  await mkdir(dirname(ralphSteerTimestampPath), { recursive: true }).catch(() => {});
  const tempPath = `${ralphSteerTimestampPath}.${process.pid}.tmp`;
  await writeFile(tempPath, `${nowIso}\n`, 'utf-8');
  await rename(tempPath, ralphSteerTimestampPath);
}

async function readRalphSteerLock(path: string): Promise<RalphSteerLockRecord | null> {
  const raw = await readFile(path, 'utf-8').catch(() => '');
  if (!raw.trim()) return null;
  try {
    const parsed = JSON.parse(raw) as Record<string, unknown>;
    const pid = parsePositivePid(parsed.pid);
    const acquiredAt = safeString(parsed.acquired_at).trim();
    if (pid === null || !acquiredAt) return null;
    return { pid, acquired_at: acquiredAt };
  } catch {
    return null;
  }
}

const RALPH_STEER_LOCK_MAX_RETRIES = 5;

async function withRalphSteerLock<T>(task: () => Promise<T>): Promise<T | null> {
  await mkdir(dirname(ralphSteerLockPath), { recursive: true }).catch(() => {});

  let acquired = false;
  for (let attempt = 0; attempt < RALPH_STEER_LOCK_MAX_RETRIES; attempt++) {
    let handle;
    try {
      handle = await open(ralphSteerLockPath, 'wx');
      const payload: RalphSteerLockRecord = {
        pid: process.pid,
        acquired_at: new Date().toISOString(),
      };
      await handle.writeFile(JSON.stringify(payload, null, 2));
      acquired = true;
      break;
    } catch (error) {
      const code = error !== null && typeof error === 'object' ? (error as NodeJS.ErrnoException).code : '';
      if (code !== 'EEXIST') throw error;
      const existing = await readRalphSteerLock(ralphSteerLockPath);
      const lockAgeMs = parseIsoMillis(existing?.acquired_at) ?? 0;
      const stale = existing !== null
        && (!isPidAlive(existing.pid) || (lockAgeMs > 0 && Date.now() - lockAgeMs > RALPH_STEER_LOCK_STALE_MS));
      if (stale) {
        await unlink(ralphSteerLockPath).catch(() => {});
        continue;
      }
      lastRalphContinueSteer.last_reason = 'global_lock_busy';
      return null;
    } finally {
      await handle?.close().catch(() => {});
    }
  }

  if (!acquired) {
    lastRalphContinueSteer.last_reason = 'global_lock_exhausted';
    return null;
  }

  try {
    return await task();
  } finally {
    const existing = await readRalphSteerLock(ralphSteerLockPath);
    if (existing?.pid === process.pid) {
      await unlink(ralphSteerLockPath).catch(() => {});
    }
  }
}

interface RalphProgressGateResult {
  allow: boolean;
  reason: string;
  progress_at: string;
  subagent_session_id?: string;
  active_subagent_thread_ids?: string[];
}

async function readRalphProgressGate(
  activeRalphState: Record<string, unknown> | null,
  now: number,
): Promise<RalphProgressGateResult> {
  const subagentSessionId = safeString(activeRalphState?.owner_codex_session_id).trim();
  if (subagentSessionId) {
    const summary = await readSubagentSessionSummary(cwd, subagentSessionId, {
      now: new Date(now),
      activeWindowMs: DEFAULT_SUBAGENT_ACTIVE_WINDOW_MS,
    });
    if ((summary?.activeSubagentThreadIds.length ?? 0) > 0) {
      return {
        allow: false,
        reason: 'subagents_active',
        progress_at: '',
        subagent_session_id: subagentSessionId,
        active_subagent_thread_ids: summary?.activeSubagentThreadIds ?? [],
      };
    }
  }

  const hudState = await readScopedJsonIfExists(stateDir, 'hud-state.json', undefined, null);
  if (!hudState || typeof hudState !== 'object') {
    return { allow: false, reason: 'progress_missing', progress_at: '', subagent_session_id: subagentSessionId };
  }

  const progressAt = safeString(hudState.last_progress_at).trim();
  if (!progressAt) {
    return { allow: false, reason: 'progress_missing', progress_at: '', subagent_session_id: subagentSessionId };
  }

  const progressMs = parseIsoMillis(progressAt);
  if (progressMs === null) {
    return { allow: false, reason: 'progress_invalid', progress_at: progressAt, subagent_session_id: subagentSessionId };
  }

  if (now - progressMs < RALPH_CONTINUE_CADENCE_MS) {
    return { allow: false, reason: 'progress_fresh', progress_at: progressAt, subagent_session_id: subagentSessionId };
  }

  return { allow: true, reason: 'progress_stale', progress_at: progressAt, subagent_session_id: subagentSessionId };
}

function shouldSkipRalphContinue(now: number, candidateIso: string): { skip: boolean; reason: string; anchorMs: number; anchorIso: string } {
  const sharedMs = parseIsoMillis(candidateIso);
  const localMs = parseIsoMillis(lastRalphContinueSteer.last_sent_at);
  const startupAnchorIso = lastRalphContinueSteer.cooldown_anchor_at;
  const startupAnchorMs = parseIsoMillis(startupAnchorIso);
  const startupCooldown = sharedMs === null && localMs === null && startupAnchorMs !== null;
  const anchorMs = sharedMs ?? localMs ?? startupAnchorMs ?? 0;
  const anchorIso = sharedMs !== null
    ? candidateIso
    : (localMs !== null ? lastRalphContinueSteer.last_sent_at : startupAnchorIso);
  return {
    skip: anchorMs > 0 && now - anchorMs < RALPH_CONTINUE_CADENCE_MS,
    reason: startupCooldown ? 'startup_cooldown' : (sharedMs !== null ? 'global_cooldown' : 'cooldown'),
    anchorMs,
    anchorIso,
  };
}

function parsePidFileRecord(raw: string): PidFileRecord | null {
  const trimmed = raw.trim();
  if (!trimmed) return null;
  try {
    const parsed = JSON.parse(trimmed) as Record<string, unknown>;
    const pid = parsePositivePid(parsed.pid);
    if (pid === null) return null;
    return {
      pid,
      parent_pid: parsePositivePid(parsed.parent_pid) ?? undefined,
      cwd: safeString(parsed.cwd) || undefined,
      started_at: safeString(parsed.started_at) || undefined,
      launch_lineage_token: safeString(parsed.launch_lineage_token) || undefined,
      process_start_identity: safeString(parsed.process_start_identity) || undefined,
      owner_token: safeString(parsed.owner_token) || undefined,
    };
  } catch {
    const pid = parsePositivePid(trimmed);
    return pid === null ? null : { pid };
  }
}

async function readPidFileRecord(path: string): Promise<PidFileRecord | null> {
  return parsePidFileRecord(await readFile(path, 'utf-8').catch(() => ''));
}

function createAuthorityBackoffState(
  reason: string,
  overrides: Partial<AuthorityBackoffState> = {},
): AuthorityBackoffState {
  return {
    active: false,
    reason,
    primary_pid: null,
    primary_last_tick_at: '',
    freshness_ms: null,
    threshold_ms: null,
    ...overrides,
  };
}

function latestWatcherTickIso(state: Record<string, unknown> | null): string {
  if (!state || typeof state !== 'object') return '';
  const candidates = [
    safeString((state.dispatch_drain as Record<string, unknown> | undefined)?.last_tick_at),
    safeString((state.leader_nudge as Record<string, unknown> | undefined)?.last_tick_at),
    safeString((state.fallback_auto_nudge as Record<string, unknown> | undefined)?.last_tick_at),
    safeString((state.ralph_continue_steer as Record<string, unknown> | undefined)?.last_state_check_at),
  ]
    .map((value) => value.trim())
    .filter(Boolean);
  let latestIso = '';
  let latestMs = -1;
  for (const candidate of candidates) {
    const parsed = parseIsoMillis(candidate);
    if (parsed === null || parsed <= latestMs) continue;
    latestMs = parsed;
    latestIso = candidate;
  }
  return latestIso;
}

async function resolveAuthorityPrimaryWatcherHealth(now = Date.now()): Promise<AuthorityBackoffState> {
  if (!authorityOnly) return createAuthorityBackoffState('not_authority');

  const existingRecord = await readPidFileRecord(pidFilePath).catch(() => null);
  if (!existingRecord) return createAuthorityBackoffState('pid_missing');
  if (existingRecord.cwd && !sameFilePath(existingRecord.cwd, cwd)) return createAuthorityBackoffState('cwd_mismatch');
  if (!isPidAlive(existingRecord.pid)) {
    return createAuthorityBackoffState('pid_stale', {
      primary_pid: existingRecord.pid,
    });
  }

  const persistedState = await readJsonObject(statePath);
  if (!persistedState) {
    return createAuthorityBackoffState('state_missing', {
      primary_pid: existingRecord.pid,
    });
  }

  const persistedPid = Math.trunc(asNumber(persistedState.pid as string | number | undefined, 0));
  if (persistedPid > 0 && persistedPid !== existingRecord.pid) {
    return createAuthorityBackoffState('state_pid_mismatch', {
      primary_pid: existingRecord.pid,
    });
  }

  const lastTickAt = latestWatcherTickIso(persistedState);
  if (!lastTickAt) {
    return createAuthorityBackoffState('tick_missing', {
      primary_pid: existingRecord.pid,
    });
  }

  const lastTickMs = parseIsoMillis(lastTickAt);
  const primaryPollMs = Math.max(50, asNumber(persistedState.poll_ms as string | number | undefined, 250));
  const thresholdMs = Math.max(1_000, primaryPollMs * 4);
  if (lastTickMs === null) {
    return createAuthorityBackoffState('tick_invalid', {
      primary_pid: existingRecord.pid,
      primary_last_tick_at: lastTickAt,
      threshold_ms: thresholdMs,
    });
  }

  const freshnessMs = now - lastTickMs;
  if (freshnessMs > thresholdMs) {
    return {
      active: false,
      reason: 'tick_stale',
      primary_pid: existingRecord.pid,
      primary_last_tick_at: lastTickAt,
      freshness_ms: freshnessMs,
      threshold_ms: thresholdMs,
    };
  }

  return {
    active: true,
    reason: 'primary_watcher_healthy',
    primary_pid: existingRecord.pid,
    primary_last_tick_at: lastTickAt,
    freshness_ms: freshnessMs,
    threshold_ms: thresholdMs,
  };
}

async function runRalphContinueSteerTick(): Promise<void> {
  const now = Date.now();
  const nowIso = new Date(now).toISOString();
  const activeRalph = await resolveActiveRalphState();
  const activePaneId = safeString(activeRalph.state?.tmux_pane_id).trim();
  lastRalphContinueSteer = {
    ...lastRalphContinueSteer,
    active: activeRalph.active,
    current_phase: safeString(activeRalph.state?.current_phase),
    last_state_check_at: nowIso,
    last_reason: activeRalph.reason,
    last_error: null,
    state_path: activeRalph.path,
    pane_id: activePaneId,
    pane_current_command: '',
    pane_start_command: '',
    subagent_session_id: safeString(activeRalph.state?.owner_codex_session_id).trim(),
    active_subagent_thread_ids: [],
    shared_timestamp_path: ralphSteerTimestampPath,
    singleton_lock_path: ralphSteerLockPath,
  };

  if (!activeRalph.active) {
    if (activeRalph.reason === 'starting_stale') {
      lastRalphContinueSteer.last_reason = 'starting_stale';
    }
    return;
  }

  const sharedBeforeLock = await readRalphSteerTimestamp();
  lastRalphContinueSteer.shared_last_sent_at = sharedBeforeLock;
  const initialCooldown = shouldSkipRalphContinue(now, sharedBeforeLock);
  if (initialCooldown.skip) {
    lastRalphContinueSteer.last_reason = initialCooldown.reason;
    if (!sharedBeforeLock && initialCooldown.reason === 'startup_cooldown') {
      lastRalphContinueSteer.cooldown_anchor_at = initialCooldown.anchorIso;
    }
    return;
  }

  const outcome = await withRalphSteerLock(async () => {
    const sharedLastSentAt = await readRalphSteerTimestamp();
    lastRalphContinueSteer.shared_last_sent_at = sharedLastSentAt;
    const cooldown = shouldSkipRalphContinue(Date.now(), sharedLastSentAt);
    if (cooldown.skip) {
      lastRalphContinueSteer.last_reason = cooldown.reason;
      if (!sharedLastSentAt && cooldown.reason === 'startup_cooldown') {
        lastRalphContinueSteer.cooldown_anchor_at = cooldown.anchorIso;
      }
      return { sent: false, skipped: true };
    }

    const progressGate = await readRalphProgressGate(activeRalph.state, Date.now());
    if (!progressGate.allow) {
      lastRalphContinueSteer.last_reason = progressGate.reason;
      lastRalphContinueSteer.subagent_session_id = progressGate.subagent_session_id ?? lastRalphContinueSteer.subagent_session_id;
      lastRalphContinueSteer.active_subagent_thread_ids = progressGate.active_subagent_thread_ids ?? [];
      return { sent: false, skipped: true };
    }

    const binding = parseRalphContinuePaneBinding(activeRalph.state);
    if (!binding) {
      lastRalphContinueSteer.last_reason = 'pane_binding_missing';
      lastRalphContinueSteer.pane_id = '';
      return { sent: false, skipped: true };
    }
    lastRalphContinueSteer.pane_id = binding.paneId;
    lastRalphContinueSteer.pane_current_command = binding.paneCurrentCommand;
    lastRalphContinueSteer.pane_start_command = binding.paneStartCommand;
    await emitRalphContinueSteer(binding, RALPH_CONTINUE_TEXT);
    await writeRalphSteerTimestamp(nowIso);
    lastRalphContinueSteer.last_sent_at = nowIso;
    lastRalphContinueSteer.shared_last_sent_at = nowIso;
    lastRalphContinueSteer.cooldown_anchor_at = nowIso;
    lastRalphContinueSteer.last_reason = 'sent';
    await eventLog({
      type: 'ralph_continue_steer',
      reason: 'sent',
      pane_id: binding.paneId,
      state_path: activeRalph.path,
      current_phase: safeString(activeRalph.state?.current_phase) || null,
      cadence_ms: RALPH_CONTINUE_CADENCE_MS,
      message: RALPH_CONTINUE_TEXT,
      shared_timestamp_path: ralphSteerTimestampPath,
    });
    return { sent: true, skipped: false };
  });

  if (outcome === null) {
    lastRalphContinueSteer.shared_last_sent_at = await readRalphSteerTimestamp();
  }
}

async function runRalphWatcherBehaviorTick(): Promise<void> {
  try {
    await runRalphContinueSteerTick();
  } catch (error) {
    const message = error instanceof Error ? error.message : safeString(error);
    lastRalphContinueSteer = {
      ...lastRalphContinueSteer,
      last_reason: 'send_failed',
      last_error: message || 'unknown_error',
    };
    await eventLog({
      type: 'ralph_continue_steer',
      reason: 'send_failed',
      pane_id: lastRalphContinueSteer.pane_id || null,
      state_path: lastRalphContinueSteer.state_path || null,
      current_phase: lastRalphContinueSteer.current_phase || null,
      error: lastRalphContinueSteer.last_error,
    });
  }
}

async function registerPidFile(): Promise<boolean> {
  // The launcher publishes and removes the record for a bound watcher.
  if (runOnce || launcherManagedPidFile) return true;
  await mkdir(dirname(pidFilePath), { recursive: true }).catch(() => {});

  const previous = await readFile(pidFilePath, 'utf-8').catch(() => null);
  const existingRecord = parsePidFileRecord(previous ?? '');
  const observedBirth = existingRecord?.process_start_identity
    ? await readProcessStartIdentity(existingRecord.pid)
    : null;
  const matchesBirth = observedBirth !== null && observedBirth === existingRecord?.process_start_identity;
  if (existingRecord?.launch_lineage_token) {
    // Standalone launches leave live or unobservable bound watchers to their owner.
    if (matchesBirth || (observedBirth === null && isPidAlive(existingRecord.pid))) return false;
  } else if (existingRecord && existingRecord.pid !== process.pid && matchesBirth) {
    const existingPid = existingRecord.pid;
    try {
      process.kill(existingPid, 'SIGTERM');
      const exitedGracefully = await waitForPidExit(existingPid);
      let forced = false;
      if (!exitedGracefully && await watcherProcessMatches(existingRecord)) {
        forced = true;
        process.kill(existingPid, 'SIGKILL');
        await waitForPidExit(existingPid, 1000, 25);
      }
      await eventLog({
        type: 'watcher_stale_pid_reaped',
        stale_pid: existingPid,
        pid_file: pidFilePath,
        forced,
      });
    } catch (error) {
      await eventLog({
        type: 'watcher_stale_pid_reap_failed',
        stale_pid: existingPid,
        pid_file: pidFilePath,
        error: error instanceof Error ? error.message : safeString(error),
      });
    }
  }

  const record: PidFileRecord = {
    pid: process.pid,
    parent_pid: parentPid,
    cwd,
    started_at: new Date(startedAt).toISOString(),
    owner_token: watcherOwnerToken,
    process_start_identity: await readProcessStartIdentity(process.pid),
  };
  const bytes = JSON.stringify(record, null, 2);
  try {
    if (!publishWatcherPidFile(pidFilePath, bytes, previous)) return false;
    standalonePidRecord = bytes;
  } catch (error) {
    await eventLog({ type: 'watcher_error', reason: 'pid_file_write_failed', error: String(error) });
  }
  return true;
}

async function removePidFileIfOwned(): Promise<void> {
  if (runOnce) return;
  try {
    let bytes = standalonePidRecord;
    if (!bytes && launcherManagedPidFile && launcherLineageToken) {
      // When the launcher exits abruptly it cannot remove the record itself.
      // Match this exact watcher instance and compare-and-delete atomically,
      // since a successor might already have published its own record.
      const current = await readFile(pidFilePath, 'utf-8');
      const record = parsePidFileRecord(current);
      if (record?.pid === process.pid && record.launch_lineage_token === launcherLineageToken) {
        const recordedBirth = record.process_start_identity;
        const observedBirth = recordedBirth ? await readProcessStartIdentity(process.pid) : null;
        // PID plus the private launch token is proof for this running child.
        // Reject contradictory birth evidence, not missing birth evidence.
        if (observedBirth === null || observedBirth === recordedBirth) bytes = current;
      }
    }
    if (bytes) removeWatcherPidFileIfUnchanged(pidFilePath, bytes);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
      await eventLog({ type: 'watcher_error', reason: 'pid_file_remove_failed', error: String(error) });
    }
  }
}

function parentLivenessLost(): boolean {
  if (!Number.isSafeInteger(parentPid) || parentPid <= 0 || parentPid === process.pid) return launcherManagedPidFile;
  return (isDirectParent && process.ppid !== parentPid) || !isPidAlive(parentPid);
}

async function parentIsGone(): Promise<boolean> {
  if (parentLivenessLost()) return true;
  if (parentPid <= 0 || parentPid === process.pid) return false;
  const now = Date.now();
  if (now < nextParentIdentityCheckAtMs) return false;
  const observed = await readProcessStartIdentity(parentPid);
  // An unreadable process table is not a different birth. Keep the pinned
  // identity and retry promptly without ending a still-live watch.
  nextParentIdentityCheckAtMs = now + (observed === null ? parentIdentityRetryIntervalMs : parentIdentityCheckIntervalMs);
  if (parentLivenessLost()) return true;
  if (observed !== null) {
    if (parentStartIdentity !== null && parentStartIdentity !== observed) return true;
    parentStartIdentity = observed;
  }
  return false;
}

async function writeState(extra: Record<string, unknown> = {}): Promise<void> {
  await mkdir(watcherStateDir, { recursive: true }).catch(() => {});
  const state = {
    pid: process.pid,
    parent_pid: parentPid,
    started_at: new Date(startedAt).toISOString(),
    cwd,
    notify_script: notifyScript,
    authority_only: authorityOnly,
    poll_ms: pollMs,
    effective_poll_ms: adaptivePollState.current_ms,
    idle_max_poll_ms: idleMaxPollMs,
    pid_file: runOnce ? null : pidFilePath,
    tracked_files: fileState.size,
    tracked_file_checks: trackedFileCheckCount,
    tracked_file_reconcile_interval_ms: trackedFileReconcileIntervalMs,
    seen_turns: seenTurnKeys.size,
    rollout_discovery: {
      interval_ms: rolloutDiscoveryIntervalMs,
      scan_count: rolloutDiscoveryScanCount,
      last_scan_at: lastRolloutDiscoveryAt,
      watching_directories: rolloutDirectoryWatchers.size,
      filename_less_events: rolloutDirectoryFilenameLessEventCount,
      watcher_retry_interval_ms: rolloutWatcherRetryIntervalMs,
      watcher_errors: Array.from(rolloutDirectoryWatchErrors, ([directory, error]) => ({ directory, error })),
    },
    dispatch_drain: {
      enabled: true,
      max_per_tick: dispatchTickMax,
      run_count: dispatchDrainRuns,
      ...lastDispatchDrain,
    },
    leader_nudge: {
      ...lastLeaderNudge,
      enabled: true,
      run_count: leaderNudgeRuns,
    },
    ralph_continue_steer: {
      ...lastRalphContinueSteer,
      enabled: true,
      cadence_ms: RALPH_CONTINUE_CADENCE_MS,
      message: RALPH_CONTINUE_TEXT,
    },
    fallback_auto_nudge: {
      ...lastFallbackAutoNudge,
      enabled: true,
      stall_ms: AUTO_NUDGE_STALL_MS,
    },
    authority_backoff: lastAuthorityBackoff,
    adaptive_poll: {
      ...adaptivePollState,
      enabled: true,
      base_ms: pollMs,
      max_ms: idleMaxPollMs,
    },
    ...extra,
  };
  await writeJsonObjectAtomically(statePath, state).catch(() => {});
}

async function writeAuthorityBackoffState(): Promise<void> {
  await mkdir(stateDir, { recursive: true }).catch(() => {});
  const existing = await readJsonObject(statePath);
  const state = existing && typeof existing === 'object'
    ? { ...existing, authority_backoff: lastAuthorityBackoff }
    : { authority_backoff: lastAuthorityBackoff };
  await writeJsonObjectAtomically(statePath, state).catch(() => {});
}

async function readJsonObject(path: string): Promise<Record<string, unknown> | null> {
  return readFile(path, 'utf-8')
    .then((content) => JSON.parse(content) as Record<string, unknown>)
    .catch(() => null);
}

async function readAutoNudgeCount(): Promise<number> {
  const parsed = await readScopedJsonIfExists(stateDir, 'auto-nudge-state.json', undefined, null);
  return Math.max(0, Math.trunc(asNumber(parsed?.nudgeCount as string | number | undefined, 0)));
}

async function readAutoNudgeState(): Promise<Record<string, unknown> | null> {
  return readScopedJsonIfExists(stateDir, 'auto-nudge-state.json', undefined, null);
}

async function runFallbackAutoNudgeTick(): Promise<void> {
  const now = Date.now();
  const nowIso = new Date(now).toISOString();
  const hudState = await readScopedJsonIfExists(stateDir, 'hud-state.json', undefined, null);

  lastFallbackAutoNudge = {
    ...lastFallbackAutoNudge,
    enabled: true,
    stall_ms: AUTO_NUDGE_STALL_MS,
    last_tick_at: nowIso,
    last_error: null,
  };

  if (!hudState) {
    lastFallbackAutoNudge.last_reason = 'hud_state_missing';
    return;
  }

  const lastTurnAt = safeString(hudState.last_turn_at);
  const turnCount = Number.isFinite(hudState.turn_count) ? hudState.turn_count as number : null;
  const lastMessage = safeString(hudState.last_agent_output || hudState.last_agent_message || '');
  const lastTurnMs = parseIsoMillis(lastTurnAt);

  lastFallbackAutoNudge.last_turn_at = lastTurnAt;
  lastFallbackAutoNudge.last_turn_count = turnCount;
  lastFallbackAutoNudge.last_message = lastMessage.slice(0, 400);

  if (!lastTurnAt || lastTurnMs === null || turnCount === null || turnCount < 1) {
    lastFallbackAutoNudge.last_reason = 'hud_state_incomplete';
    return;
  }
  if (!lastMessage.trim()) {
    lastFallbackAutoNudge.last_reason = 'no_last_message';
    return;
  }
  if (now - lastTurnMs < AUTO_NUDGE_STALL_MS) {
    lastFallbackAutoNudge.last_reason = 'recent_turn_activity';
    return;
  }

  // maybeAutoNudge probes tmux/git via ~10 child processes; re-check an unchanged hud turn at most once a minute.
  const turnKey = `${turnCount}|${lastTurnAt}`;
  if (
    evaluatedAutoNudgeTurn?.key === turnKey
    && (evaluatedAutoNudgeTurn.reason === 'already_nudged_for_signature'
      || Date.now() - evaluatedAutoNudgeTurn.at < AUTO_NUDGE_TURN_RECHECK_MS)
  ) {
    lastFallbackAutoNudge.last_reason = evaluatedAutoNudgeTurn.reason;
    return;
  }

  const signature = await resolveAutoNudgeSignature(stateDir, {
    type: 'agent-turn-complete',
    cwd,
    source: 'notify-fallback-watcher-stall',
    'thread-id': 'notify-fallback-watcher-stall',
    'turn-id': `stalled-turn-${turnCount}`,
    'input-messages': ['[notify-fallback] synthesized from stalled hud-state'],
    'last-assistant-message': lastMessage,
  }, lastMessage);
  const persistedAutoNudgeState = await readAutoNudgeState();
  const autoNudgeConfig = await loadAutoNudgeConfig();
  const semanticSignature = normalizeAutoNudgeSignatureText(lastMessage);
  if (signature && safeString(persistedAutoNudgeState?.lastSignature) === signature) {
    lastFallbackAutoNudge.last_reason = 'already_nudged_for_signature';
    lastFallbackAutoNudge.last_nudged_signature = signature;
    return;
  }
  const lastNudgeAtMs = parseIsoMillis(safeString(persistedAutoNudgeState?.lastNudgeAt));
  if (
    semanticSignature
    && safeString(persistedAutoNudgeState?.lastSemanticSignature) === semanticSignature
    && autoNudgeConfig.ttlMs > 0
    && lastNudgeAtMs !== null
    && (now - lastNudgeAtMs) < autoNudgeConfig.ttlMs
  ) {
    lastFallbackAutoNudge.last_reason = 'ttl_active';
    lastFallbackAutoNudge.last_nudged_signature = signature;
    return;
  }

  const beforeCount = await readAutoNudgeCount();
  evaluatedAutoNudgeTurn = { key: turnKey, reason: 'eligible_but_not_sent', at: Date.now() };
  await maybeAutoNudge({
    cwd,
    stateDir,
    logsDir,
    payload: {
      type: 'agent-turn-complete',
      cwd,
      source: 'notify-fallback-watcher-stall',
      'thread-id': 'notify-fallback-watcher-stall',
      'turn-id': `stalled-turn-${turnCount}`,
      'input-messages': ['[notify-fallback] synthesized from stalled hud-state'],
      'last-assistant-message': lastMessage,
    },
  });
  const afterCount = await readAutoNudgeCount();

  if (afterCount > beforeCount) {
    evaluatedAutoNudgeTurn = { key: turnKey, reason: 'already_nudged_for_signature', at: Date.now() };
    lastFallbackAutoNudge.last_nudged_signature = signature;
    lastFallbackAutoNudge.last_nudged_at = nowIso;
    lastFallbackAutoNudge.last_reason = 'sent';
    await eventLog({
      type: 'fallback_auto_nudge_tick',
      reason: 'sent',
      turn_count: turnCount,
      last_turn_at: lastTurnAt,
      stall_ms: AUTO_NUDGE_STALL_MS,
    });
    return;
  }

  lastFallbackAutoNudge.last_reason = 'eligible_but_not_sent';
}

async function requestShutdown(reason: string, signal: string | null = null): Promise<void> {
  if (shutdownPromise) return shutdownPromise;
  stopping = true;
  closeRolloutDirectoryWatchers();
  shutdownPromise = (async () => {
    await terminateActiveNotifyHookChild();
    await activeDeliveryPromise?.catch(() => undefined);
    await writeState({ stop_reason: reason, stop_signal: signal, stopping: true });
    await eventLog({
      type: 'watcher_stop',
      signal,
      reason,
      parent_pid: parentPid,
      pid_file: runOnce ? null : pidFilePath,
    });
    await removePidFileIfOwned();
    process.exit(0);
  })();
  return shutdownPromise;
}

async function enforceLifecycleGuards(): Promise<boolean> {
  if (runOnce) return false;
  if (await parentIsGone()) {
    // A launcher-owned watcher cannot be kept alive by residual mode state.
    // Unbound standalone control-plane watchers retain their existing deferral.
    if (launcherManagedPidFile) {
      await requestShutdown('parent_gone');
      return true;
    }
    const activeRalph = await resolveActiveRalphState();
    if (activeRalph.active) {
      const currentPhase = safeString(activeRalph.state?.current_phase);
      const nextParentGuard: ParentGuardState = {
        reason: 'parent_gone_deferred_for_active_ralph',
        state_path: activeRalph.path,
        current_phase: currentPhase,
      };
      if (
        lastParentGuard.reason !== nextParentGuard.reason
        || lastParentGuard.state_path !== nextParentGuard.state_path
        || lastParentGuard.current_phase !== nextParentGuard.current_phase
        || lastParentGuard.team_name !== nextParentGuard.team_name
        || lastParentGuard.pane_count !== nextParentGuard.pane_count
      ) {
        await eventLog({
          type: 'watcher_parent_guard',
          reason: nextParentGuard.reason,
          state_path: nextParentGuard.state_path,
          current_phase: currentPhase || null,
        });
        lastParentGuard = nextParentGuard;
      }
      return false;
    }

    const activeTeam = await resolveActiveTeamState();
    if (activeTeam.active) {
      const currentPhase = safeString(activeTeam.state?.current_phase);
      const nextParentGuard: ParentGuardState = {
        reason: 'parent_gone_deferred_for_active_team',
        state_path: activeTeam.path,
        current_phase: currentPhase,
        team_name: activeTeam.team_name,
        pane_count: activeTeam.pane_count,
      };
      if (
        lastParentGuard.reason !== nextParentGuard.reason
        || lastParentGuard.state_path !== nextParentGuard.state_path
        || lastParentGuard.current_phase !== nextParentGuard.current_phase
        || lastParentGuard.team_name !== nextParentGuard.team_name
        || lastParentGuard.pane_count !== nextParentGuard.pane_count
      ) {
        await eventLog({
          type: 'watcher_parent_guard',
          reason: nextParentGuard.reason,
          state_path: nextParentGuard.state_path,
          current_phase: currentPhase || null,
          team_name: activeTeam.team_name,
          pane_count: activeTeam.pane_count,
        });
        lastParentGuard = nextParentGuard;
      }
      return false;
    }

    lastParentGuard = { reason: '', state_path: '', current_phase: '' };
    await requestShutdown('parent_gone');
    return true;
  }
  return false;
}

function sessionDirs(): string[] {
  const now = new Date();
  const today = join(
    codexHome(),
    'sessions',
    String(now.getUTCFullYear()),
    String(now.getUTCMonth() + 1).padStart(2, '0'),
    String(now.getUTCDate()).padStart(2, '0')
  );
  const yesterdayDate = new Date(now.getTime() - 24 * 60 * 60 * 1000);
  const yesterday = join(
    codexHome(),
    'sessions',
    String(yesterdayDate.getUTCFullYear()),
    String(yesterdayDate.getUTCMonth() + 1).padStart(2, '0'),
    String(yesterdayDate.getUTCDate()).padStart(2, '0')
  );
  return Array.from(new Set([today, yesterday]));
}

function markTrackedFilesInDirectoryDirty(dir: string): void {
  for (const path of fileState.keys()) {
    if (dirname(path) === dir) dirtyTrackedFiles.add(path);
  }
}

function requestRolloutDiscoveryAfter(delayMs: number): void {
  const requestedAtMs = Date.now() + delayMs;
  if (!rolloutDiscoveryPending || rolloutDiscoveryPendingAtMs === 0) {
    rolloutDiscoveryPendingAtMs = requestedAtMs;
  } else {
    rolloutDiscoveryPendingAtMs = Math.min(rolloutDiscoveryPendingAtMs, requestedAtMs);
  }
  rolloutDiscoveryPending = true;
}

function flushFilenameLessDirtyDirectories(now: number): boolean {
  if (filenameLessDirtyDirectories.size === 0
    || now - lastFilenameLessFileCheckAtMs < trackedFileFilenameLessEventCooldownMs) return false;
  for (const dir of filenameLessDirtyDirectories) markTrackedFilesInDirectoryDirty(dir);
  filenameLessDirtyDirectories.clear();
  lastFilenameLessFileCheckAtMs = now;
  return true;
}

function handleRolloutDirectoryEvent(dir: string, filename: string | Buffer | null): void {
  const name = filename?.toString();
  if (!name) {
    rolloutDirectoryFilenameLessEventCount += 1;
    includeRecentRolloutEventsOnNextDiscovery = true;
    filenameLessDirtyDirectories.add(dir);
    const now = Date.now();
    flushFilenameLessDirtyDirectories(now);
    requestRolloutDiscoveryAfter(rolloutDiscoveryFilenameLessEventCooldownMs);
    return;
  }
  if (!name.startsWith('rollout-') || !name.endsWith('.jsonl')) return;

  const path = join(dir, name);
  if (fileState.has(path)) {
    dirtyTrackedFiles.add(path);
    return;
  }
  if (path !== boundRolloutPath && !sessionDirs().includes(dir)) return;
  if (knownRolloutPaths.has(path)) return;
  newRolloutPaths.add(path);
  requestRolloutDiscoveryAfter(rolloutDiscoveryNamedEventCooldownMs);
}

function recordRolloutDirectoryWatchError(dir: string, error: unknown): void {
  const message = error instanceof Error ? error.message : safeString(error);
  rolloutDirectoryWatchErrors.set(dir, (message || 'unknown watch error').slice(0, 240));
  rolloutDirectoryWatcherRetryAtMs = Date.now() + rolloutWatcherRetryIntervalMs;
  includeRecentRolloutEventsOnNextDiscovery = true;
}

function refreshRolloutDirectoryWatchers(): void {
  const isInitialDiscovery = rolloutDiscoveryScanCount === 0;
  const wantedDirs = new Set(sessionDirs());
  if (boundRolloutPath) wantedDirs.add(dirname(boundRolloutPath));
  const existingDirs = new Set(Array.from(wantedDirs).filter((dir) => existsSync(dir)));
  for (const [dir, watcher] of rolloutDirectoryWatchers) {
    if (existingDirs.has(dir)) continue;
    watcher.close();
    rolloutDirectoryWatchers.delete(dir);
  }
  for (const dir of rolloutDirectoryWatchErrors.keys()) {
    if (!existingDirs.has(dir)) rolloutDirectoryWatchErrors.delete(dir);
  }
  if (rolloutDirectoryWatchErrors.size === 0) rolloutDirectoryWatcherRetryAtMs = 0;

  for (const dir of existingDirs) {
    if (rolloutDirectoryWatchers.has(dir)) continue;
    const recovering = rolloutDirectoryWatchErrors.has(dir);
    try {
      const watcher = watchDirectory(dir, { persistent: false }, (_eventType, filename) => {
        handleRolloutDirectoryEvent(dir, filename);
      });
      watcher.on('error', (error) => {
        if (rolloutDirectoryWatchers.get(dir) !== watcher) return;
        rolloutDirectoryWatchers.delete(dir);
        watcher.close();
        recordRolloutDirectoryWatchError(dir, error);
        requestRolloutDiscoveryAfter(0);
        lastTrackedFileReconcileAtMs = 0;
      });
      rolloutDirectoryWatchers.set(dir, watcher);
      rolloutDirectoryWatchErrors.delete(dir);
      if (!isInitialDiscovery) includeRecentRolloutEventsOnNextDiscovery = true;
      if (recovering) {
        requestRolloutDiscoveryAfter(0);
        lastTrackedFileReconcileAtMs = 0;
      }
    } catch (error) {
      recordRolloutDirectoryWatchError(dir, error);
    }
  }
  if (rolloutDirectoryWatchErrors.size === 0) rolloutDirectoryWatcherRetryAtMs = 0;
}

function retryFailedRolloutDirectoryWatchersIfDue(now: number): void {
  if (rolloutDirectoryWatchErrors.size === 0 || now < rolloutDirectoryWatcherRetryAtMs) return;
  rolloutDirectoryWatcherRetryAtMs = now + rolloutWatcherRetryIntervalMs;
  refreshRolloutDirectoryWatchers();
}

function closeRolloutDirectoryWatchers(): void {
  for (const watcher of rolloutDirectoryWatchers.values()) watcher.close();
  rolloutDirectoryWatchers.clear();
}

async function readFirstLine(handle: FileHandle): Promise<string> {
  const chunks: Buffer[] = [];
  let offset = 0;
  // The first JSONL record can include instructions; never read a whole
  // growing rollout merely to check its thread identity.
  while (offset < 1024 * 1024) {
    const buffer = Buffer.allocUnsafe(16 * 1024);
    const { bytesRead } = await handle.read(buffer, 0, buffer.length, offset);
    if (bytesRead === 0) return '';
    const chunk = buffer.subarray(0, bytesRead);
    const newline = chunk.indexOf(10);
    if (newline !== -1) return Buffer.concat([...chunks, chunk.subarray(0, newline)]).toString('utf8');
    chunks.push(chunk);
    offset += bytesRead;
  }
  return '';
}

function parseSessionMeta(line: string): { threadId: string; cwd: string } | null {
  let parsed: Record<string, unknown>;
  try {
    parsed = JSON.parse(line) as Record<string, unknown>;
  } catch {
    return null;
  }
  if (!parsed || parsed.type !== 'session_meta' || !parsed.payload) return null;
  const payload = parsed.payload as Record<string, unknown>;
  const threadId = safeString(payload.id);
  if (!threadId) return null;
  return { threadId, cwd: safeString(payload.cwd) };
}

async function findBoundRollout(threadId: string): Promise<string | null> {
  // Codex stores resumed threads in their original dated directory. Search
  // by exact ID, never by recency alone, and validate the actual file header.
  const recentDirs = new Set(sessionDirs());
  const suffix = `-${threadId}.jsonl`;
  async function inDirectory(dir: string): Promise<string | null> {
    const entries = await readdir(dir, { withFileTypes: true }).catch(() => []);
    for (const entry of entries) {
      if (!entry.isFile() || !entry.name.startsWith('rollout-') || !entry.name.endsWith(suffix)) continue;
      const path = join(dir, entry.name);
      const handle = await open(path, 'r').catch(() => null);
      if (!handle) continue;
      try {
        const header = parseSessionMeta(await readFirstLine(handle));
        if (header?.threadId === threadId && header.cwd === cwd) return path;
      } catch {
        // The rollout can change or disappear while it is being discovered.
      } finally {
        await handle.close().catch(() => {});
      }
    }
    return null;
  }
  for (const dir of recentDirs) {
    const path = await inDirectory(dir);
    if (path) return path;
  }
  async function dateSubdirs(dir: string, pattern: RegExp): Promise<string[]> {
    const entries = await readdir(dir, { withFileTypes: true }).catch(() => []);
    return entries.filter((entry) => entry.isDirectory() && pattern.test(entry.name))
      .map((entry) => join(dir, entry.name)).sort().reverse();
  }
  for (const year of await dateSubdirs(join(codexHome(), 'sessions'), /^\d{4}$/)) {
    for (const month of await dateSubdirs(year, /^\d{2}$/)) {
      for (const day of await dateSubdirs(month, /^\d{2}$/)) {
        if (recentDirs.has(day)) continue;
        const path = await inDirectory(day);
        if (path) return path;
      }
    }
  }
  return null;
}

async function refreshBoundRollout(now: number): Promise<void> {
  if (!runOnce && now < nextRolloutBindingCheckAtMs) return;
  nextRolloutBindingCheckAtMs = now + rolloutBindingCheckIntervalMs;
  const session = await readSessionState(cwd).catch(() => null);
  const owner = normalizeValidSessionId(process.env.OMX_SESSION_ID);
  const threadId = session && isSessionStateAuthoritativeForCwd(session, cwd)
    && (!owner || owner === normalizeValidSessionId(session.session_id))
    ? normalizeValidSessionId(session.native_session_id) : '';
  if (threadId !== boundNativeThreadId) nextBoundRolloutLookupAtMs = 0;
  if (now < nextBoundRolloutLookupAtMs) return;
  nextBoundRolloutLookupAtMs = now + rolloutDiscoveryIntervalMs;
  if (threadId === boundNativeThreadId && boundRolloutPath
    && (await stat(boundRolloutPath).catch(() => null))?.isFile()) return;
  const previous = boundRolloutPath;
  boundNativeThreadId = threadId;
  boundRolloutPath = threadId ? await findBoundRollout(threadId) : null;
  if (previous === boundRolloutPath) return;
  if (previous && !sessionDirs().includes(dirname(previous))) {
    fileState.delete(previous);
    knownRolloutPaths.delete(previous);
    dirtyTrackedFiles.delete(previous);
    newRolloutPaths.delete(previous);
  }
  requestRolloutDiscoveryAfter(0);
}

async function discoverRolloutFiles(): Promise<string[]> {
  rolloutDiscoveryScanCount += 1;
  lastRolloutDiscoveryAt = new Date().toISOString();
  const discovered = new Set<string>();
  if (boundRolloutPath) discovered.add(boundRolloutPath);
  for (const dir of sessionDirs()) {
    if (!existsSync(dir)) continue;
    const names = await readdir(dir).catch(() => [] as string[]);
    for (const name of names) {
      if (!name.startsWith('rollout-') || !name.endsWith('.jsonl')) continue;
      const path = join(dir, name);
      const st = await stat(path).catch(() => null);
      if (!st) continue;
      if (st.mtimeMs < startedAt - fileWindowMs) continue;
      discovered.add(path);
    }
  }
  return [...discovered].sort();
}

function turnKey(threadId: string, turnId: string): string {
  return `${threadId || 'no-thread'}|${turnId || 'no-turn'}`;
}

async function buildNotifyPayload(threadId: string, turnId: string, lastMessage: string, idleVeto: boolean): Promise<Record<string, unknown>> {
  const session = await readSessionState(cwd).catch(() => null);
  const payloadSessionId = normalizeValidSessionId(session?.session_id) || threadId;
  return {
    type: 'agent-turn-complete',
    cwd,
    session_id: payloadSessionId,
    'thread-id': threadId,
    'turn-id': turnId,
    'input-messages': ['[notify-fallback] synthesized from rollout task_complete'],
    'last-assistant-message': lastMessage || '',
    source: 'notify-fallback-watcher',
    ...(idleVeto ? { omx_idle_veto: true } : {}),
  };
}

async function invokeNotifyHook(payload: Record<string, unknown>): Promise<{ spawned: boolean; childPid?: number; status?: number | null; signal?: string | null; error?: unknown; timedOut?: boolean; authorityDeadline?: boolean; terminationUnconfirmed?: boolean }> {
  if (stopping || (launcherManagedPidFile && (await parentIsGone() || stopping))) {
    return { spawned: false, error: new Error('launcher_gone_or_stopping') };
  }
  // No await between the final stopping check and spawning the hook: shutdown
  // may already have inspected the child slot while the parent probe awaited.
  return new Promise((resolveInvoke) => {
    let settled = false;
    let spawned = false;
    let timedOut = false;
    let deadlineTimedOut = false;
    const child = spawn(process.execPath, [notifyScript, JSON.stringify(payload)], {
      cwd,
      stdio: 'ignore',
      env: { ...process.env, OMX_NOTIFY_HOOK_TRUSTED_MANAGED_CWD: cwd },
      windowsHide: true,
    });
    const close = new Promise<{ status: number | null; signal: string | null }>((resolveClose) => {
      child.once('close', (status, signal) => resolveClose({ status, signal }));
    });
    activeNotifyHookChild = child;
    activeNotifyHookClose = close;
    const finish = (result: { spawned: boolean; childPid?: number; status?: number | null; signal?: string | null; error?: unknown; timedOut?: boolean; authorityDeadline?: boolean; terminationUnconfirmed?: boolean }) => {
      if (settled) return;
      settled = true;
      clearTimeout(hookTimeout);
      if (deadlineTimeout !== undefined) clearTimeout(deadlineTimeout);
      if (activeNotifyHookChild === child) {
        activeNotifyHookChild = null;
        activeNotifyHookClose = null;
        activeNotifyHookTermination = null;
      }
      resolveInvoke(result);
    };
    const stopForTimeout = async (isDeadline: boolean) => {
      if (settled) return;
      if (isDeadline) deadlineTimedOut = true;
      else timedOut = true;
      const confirmed = await terminateActiveNotifyHookChild();
      const closed = await Promise.race([close, sleep(2_000).then(() => null)]);
      finish({ spawned: true, childPid: child.pid, status: closed?.status ?? null, signal: closed?.signal ?? null, timedOut, authorityDeadline: deadlineTimedOut, terminationUnconfirmed: !confirmed || closed === null, error: isDeadline ? new Error('authority_deadline') : new Error('hook_timeout') });
    };
    const hookTimeout = setTimeout(() => { void stopForTimeout(false); }, 10_000);
    const deadlineTimeout = onceDeadlineAtMs === undefined
      ? undefined
      : setTimeout(() => { void stopForTimeout(true); }, Math.max(0, onceDeadlineAtMs - Date.now()));
    child.once('error', (error) => finish({ spawned, childPid: child.pid, error }));
    child.once('spawn', () => { spawned = true; });
    void close.then(({ status, signal }) => finish({ spawned, childPid: child.pid, status, signal }));
  });
}

function parseRolloutEvent(line: string): Record<string, unknown> | null {
  try {
    const parsed: unknown = JSON.parse(line);
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return null;
    const event = parsed as Record<string, unknown>;
    const payload = event.payload as Record<string, unknown> | null | undefined;
    if (event.type === 'response_item') {
      return payload?.type === 'function_call_output'
        || (payload?.type === 'function_call' && payload.name === ASYNC_QUESTION_TOOL)
        ? event : null;
    }
    if (event.type !== 'event_msg') return null;
    return payload?.type === 'task_started' || payload?.type === 'task_complete' ? event : null;
  } catch {
    return null;
  }
}

async function processLine(
  meta: WatcherFileMeta,
  parsed: Record<string, unknown> | null,
  filePath: string,
  laterStartedTurn?: string,
): Promise<void> {
  if (!parsed || !parsed.payload) return;
  const event = parsed.payload as Record<string, unknown>;
  if (parsed.type === 'response_item') {
    // We never use free-form messages or other tool calls as question evidence.
    if (event.type === 'function_call_output' && !meta.pendingQuestions?.size) return;
    const evtTs = Date.parse(safeString(parsed.timestamp));
    const queued = observeQueuedQuestion(meta.pendingQuestions ??= new Map(), event,
      evtTs, startedAt - 3000, Date.now() + 5 * 60 * 1000);
    if (!queued) return;
    const session = await readSessionState(cwd).catch(() => null);
    const sessionId = normalizeValidSessionId(session?.session_id);
    const owner = normalizeValidSessionId(process.env.OMX_SESSION_ID);
    if (!sessionId || !session || !isSessionStateAuthoritativeForCwd(session, cwd)
      || normalizeValidSessionId(session.native_session_id) !== meta.threadId
      || (owner && owner !== sessionId)) return;
    const deliveryId = `queued-question:${queued.callId}`;
    await deliverRolloutNotification(meta, filePath, deliveryId, evtTs, {
      type: QUEUED_QUESTION_NOTIFY_TYPE,
      cwd,
      session_id: sessionId,
      'thread-id': meta.threadId,
      'turn-id': deliveryId,
      question: queued.question,
      source: 'notify-fallback-watcher',
    });
    return;
  }
  if (parsed.type !== 'event_msg') return;
  if (event.type !== 'task_complete') return;
  const turnId = safeString(event.turn_id);
  const idleVeto = event.error != null || Boolean(laterStartedTurn && laterStartedTurn !== turnId);
  const evtTs = Date.parse(safeString(parsed.timestamp));
  const key = turnKey(meta.threadId, turnId);
  if (!turnId || !Number.isFinite(evtTs) || evtTs > Date.now() + 5 * 60 * 1000 || evtTs < startedAt - 3000) {
    seenTurnKeys.add(key);
    return;
  }
  if (seenTurnKeys.has(key)) return;
  const payload = await buildNotifyPayload(
    meta.threadId,
    turnId,
    safeString(event.last_agent_message),
    idleVeto,
  );
  await deliverRolloutNotification(meta, filePath, turnId, evtTs, payload);
}

async function deliverRolloutNotification(
  meta: WatcherFileMeta,
  filePath: string,
  turnId: string,
  evtTs: number,
  payload: Record<string, unknown>,
): Promise<void> {
  const key = turnKey(meta.threadId, turnId);
  if (seenTurnKeys.has(key)) return;
  let spawnResult: Awaited<ReturnType<typeof invokeNotifyHook>> | undefined;
  const deliveryPromise = deliverNotifyFallback({
    stateDir,
    threadId: meta.threadId,
    turnId,
    eventTimestampMs: evtTs,
    rolloutPath: filePath,
    watcherMode: runOnce ? 'once' : 'persistent',
    deadlineAtMs: onceDeadlineAtMs,
    stopping: () => stopping,
    spawnHook: async () => {
      spawnResult = await invokeNotifyHook(payload);
      return spawnResult;
    },
  });
  activeDeliveryPromise = deliveryPromise;
  const result = await deliveryPromise.finally(() => {
    if (activeDeliveryPromise === deliveryPromise) activeDeliveryPromise = null;
  });
  if (result.kind === 'retry_eligible' && !stopping && (onceDeadlineAtMs === undefined || Date.now() + 250 < onceDeadlineAtMs)) {
    await sleep(250);
    await deliverRolloutNotification(meta, filePath, turnId, evtTs, payload);
    return;
  }
  seenTurnKeys.add(key);
  if (result.kind !== 'acquired_effect') {
    await eventLog({ type: 'fallback_notify_claim', thread_id: meta.threadId, turn_id: turnId, file: filePath, reason: 'reason' in result ? result.reason : result.kind, attempt: 'attempt' in result ? result.attempt : undefined });
  }
  if (spawnResult?.spawned) {
    await eventLog({
      type: 'fallback_notify',
      ok: spawnResult.status === 0,
      thread_id: meta.threadId,
      turn_id: turnId,
      file: filePath,
      reason: spawnResult.status === 0 ? 'sent' : 'notify_hook_failed',
      error: spawnResult.status === 0 ? undefined : String(spawnResult.error || '').slice(0, 240),
    });
  }
}

async function ensureTrackedFiles(includeRecentEvents = false): Promise<void> {
  const files = await discoverRolloutFiles();
  for (const path of files) {
    if (fileState.has(path) || knownRolloutPaths.has(path)) continue;
    const handle = await open(path, 'r').catch(() => null);
    if (!handle) continue;
    try {
      const sessionMeta = parseSessionMeta(await readFirstLine(handle));
      const fileStat = await handle.stat();
      if (!sessionMeta || !fileStat.isFile()) continue;
      if (sessionMeta.cwd !== cwd || (path === boundRolloutPath && sessionMeta.threadId !== boundNativeThreadId)) {
        knownRolloutPaths.add(path);
        newRolloutPaths.delete(path);
        continue;
      }
      const size = fileStat.size || 0;
      // Later scans may recover rollouts whose filesystem event was dropped.
      const replayRecentEvents = runOnce
        || includeRecentEvents
        || rolloutDiscoveryScanCount > 1
        || newRolloutPaths.has(path);
      let offset = replayRecentEvents ? 0 : size;
      if (path === boundRolloutPath && !sessionDirs().includes(dirname(path))) {
        // Existing historical rollouts can be large. Recover only a bounded
        // tail for calls already written after startup, then follow appends.
        offset = size;
        if (fileStat.mtimeMs >= startedAt - 3000) {
          const start = Math.max(0, size - maxResumedRolloutBackfillBytes);
          if (start === 0) offset = 0;
          else {
            const tail = await readFileDelta(handle, start, size);
            const newline = tail.bytes.indexOf(10);
            if (newline !== -1) offset = start + newline + 1;
          }
        }
      }
      fileState.set(path, {
        threadId: sessionMeta.threadId, fileIdentity: `${fileStat.dev}:${fileStat.ino}`,
        offset, partial: '', decoder: new StringDecoder('utf8'),
      });
      knownRolloutPaths.add(path);
      if (offset < size) dirtyTrackedFiles.add(path);
      newRolloutPaths.delete(path);
    } catch {
      // Retry transient rollout I/O on later discoveries.
    } finally {
      await handle.close().catch(() => {});
    }
  }
}

async function ensureTrackedFilesWhenDue(): Promise<void> {
  const now = Date.now();
  await refreshBoundRollout(now);
  if (!runOnce) retryFailedRolloutDirectoryWatchersIfDue(now);
  const reconciliationDue = now - lastRolloutDiscoveryAtMs >= rolloutDiscoveryIntervalMs;
  const eventScanDue = rolloutDiscoveryPending && now >= rolloutDiscoveryPendingAtMs;
  if (!reconciliationDue && !eventScanDue) return;
  rolloutDiscoveryPending = false;
  rolloutDiscoveryPendingAtMs = 0;
  lastRolloutDiscoveryAtMs = now;
  if (!runOnce) refreshRolloutDirectoryWatchers();
  const includeRecentEvents = includeRecentRolloutEventsOnNextDiscovery;
  includeRecentRolloutEventsOnNextDiscovery = false;
  await ensureTrackedFiles(includeRecentEvents);
}

function splitBufferedLines(partial: string, delta: string): { lines: string[]; partial: string } {
  const merged = partial + delta;
  const lines = merged.split('\n');
  return {
    lines,
    partial: lines.pop() || '',
  };
}

async function readFileDelta(
  handle: FileHandle,
  offset: number,
  currentSize: number,
): Promise<{ bytes: Buffer; nextOffset: number }> {
  const length = currentSize - offset;
  if (length <= 0) return { bytes: Buffer.alloc(0), nextOffset: offset };
  const buffer = Buffer.allocUnsafe(length);
  let totalBytesRead = 0;
  while (totalBytesRead < length) {
    const { bytesRead } = await handle.read(
      buffer,
      totalBytesRead,
      length - totalBytesRead,
      offset + totalBytesRead,
    );
    if (bytesRead === 0) break;
    totalBytesRead += bytesRead;
  }
  return { bytes: buffer.subarray(0, totalBytesRead), nextOffset: offset + totalBytesRead };
}

async function readTrackedEvents(path: string, meta: WatcherFileMeta): Promise<Array<Record<string, unknown> | null>> {
  const handle = await open(path, 'r');
  try {
    const fileStat = await handle.stat();
    if (!fileStat.isFile()) return [];
    const identity = `${fileStat.dev}:${fileStat.ino}`;
    const reset = identity !== meta.fileIdentity || fileStat.size < meta.offset;
    const headerMatches = async () => {
      const header = parseSessionMeta(await readFirstLine(handle));
      return header?.threadId === meta.threadId && header.cwd === cwd;
    };
    const forget = () => {
      fileState.delete(path);
      knownRolloutPaths.delete(path);
      newRolloutPaths.add(path);
      requestRolloutDiscoveryAfter(0);
    };
    if (reset) {
      if (!(await headerMatches())) {
        forget();
        return [];
      }
      meta.fileIdentity = identity;
      meta.offset = 0;
      meta.partial = '';
      meta.decoder = new StringDecoder('utf8');
      meta.pendingQuestions?.clear();
    }
    if (fileStat.size <= meta.offset) return [];
    const { bytes, nextOffset } = await readFileDelta(handle, meta.offset, fileStat.size);
    meta.offset = nextOffset;
    const buffered = splitBufferedLines(meta.partial, meta.decoder.write(bytes));
    meta.partial = buffered.partial;
    const events = buffered.lines.filter((line) => line.trim()).map(parseRolloutEvent);
    // Also protect in-place rewrites that regrow past the old offset.
    // Check the header from the same open file that supplied the question.
    const hasQuestionEvidence = events.some((event) => event?.type === 'response_item'
      && (meta.pendingQuestions?.size || (event.payload as Record<string, unknown>).type === 'function_call'));
    if (hasQuestionEvidence && !(await headerMatches())) {
      forget();
      return [];
    }
    return events;
  } finally {
    await handle.close().catch(() => {});
  }
}

async function pollFiles(): Promise<number> {
  let processedCount = 0;
  flushFilenameLessDirtyDirectories(Date.now());
  const reconcileDue = runOnce || Date.now() - lastTrackedFileReconcileAtMs >= trackedFileReconcileIntervalMs;
  const pathsToCheck = reconcileDue ? new Set(fileState.keys()) : new Set(dirtyTrackedFiles);
  if (reconcileDue && !runOnce) lastTrackedFileReconcileAtMs = Date.now();

  for (const path of pathsToCheck) {
    dirtyTrackedFiles.delete(path);
    const meta = fileState.get(path);
    if (!meta) continue;
    trackedFileCheckCount += 1;
    const events = await readTrackedEvents(path, meta).catch(() => []);
    const lines = events.map((parsed) => ({
      parsed,
      laterStartedTurn: undefined as string | undefined,
    }));
    let laterStartedTurn: string | undefined;
    // Preserve order for bookkeeping, but a start already present in this
    // decoded batch means the previous completion no longer proves idle.
    for (let i = lines.length - 1; i >= 0; i -= 1) {
      const line = lines[i];
      line.laterStartedTurn = laterStartedTurn;
      if (line.parsed?.type !== 'event_msg') continue;
      const event = line.parsed.payload as Record<string, unknown> | undefined;
      if (event?.type === 'task_started') {
        laterStartedTurn = safeString(event.turn_id) || laterStartedTurn;
      }
    }
    for (const { parsed, laterStartedTurn } of lines) {
      await processLine(meta, parsed, path, laterStartedTurn);
      processedCount += 1;
    }
  }
  return processedCount;
}

async function runLeaderNudgeTick(): Promise<boolean> {
  const startedIso = new Date().toISOString();
  const leaderOnly = safeString(process.env.OMX_TEAM_WORKER || '').trim() === '';
  const staleThresholdMs = resolveLeaderStalenessThresholdMs();

  if (!leaderOnly) {
    leaderNudgeRuns += 1;
    lastLeaderNudge = {
      enabled: true,
      leader_only: false,
      stale_threshold_ms: staleThresholdMs,
      precomputed_leader_stale: null,
      last_tick_at: startedIso,
      last_error: 'worker_context',
    };
    return false;
  }

  const activeTeam = await resolveActiveTeamState();
  if (!activeTeam.active) {
    leaderNudgeRuns += 1;
    lastLeaderNudge = {
      enabled: true,
      leader_only: true,
      stale_threshold_ms: staleThresholdMs,
      precomputed_leader_stale: false,
      last_tick_at: startedIso,
      last_error: `inactive_team:${activeTeam.reason}`,
    };
    return false;
  }

  try {
    const preComputedLeaderStale = await isLeaderStale(stateDir, staleThresholdMs, Date.now());
    await maybeNudgeTeamLeader({
      cwd,
      stateDir,
      logsDir,
      preComputedLeaderStale,
      allowFreshMailboxNudges: false,
      source: 'notify_fallback_watcher',
    });
    leaderNudgeRuns += 1;
    lastLeaderNudge = {
      enabled: true,
      leader_only: true,
      stale_threshold_ms: staleThresholdMs,
      precomputed_leader_stale: preComputedLeaderStale,
      last_tick_at: startedIso,
      last_error: null,
    };
    const reason = preComputedLeaderStale ? 'leader_nudge_checked' : 'leader_nudge_skipped_not_stale';
    if (shouldLogLeaderNudgeTick(reason)) {
      await eventLog({
        type: 'leader_nudge_tick',
        leader_only: true,
        run_count: leaderNudgeRuns,
        stale_threshold_ms: staleThresholdMs,
        precomputed_leader_stale: preComputedLeaderStale,
        reason,
      });
    }
    return preComputedLeaderStale;
  } catch (err) {
    leaderNudgeRuns += 1;
    lastLeaderNudge = {
      enabled: true,
      leader_only: true,
      stale_threshold_ms: staleThresholdMs,
      precomputed_leader_stale: null,
      last_tick_at: startedIso,
      last_error: err instanceof Error ? err.message : safeString(err),
    };
    await eventLog({
      type: 'leader_nudge_tick',
      leader_only: true,
      run_count: leaderNudgeRuns,
      stale_threshold_ms: staleThresholdMs,
      reason: 'leader_nudge_failed',
      error: lastLeaderNudge.last_error,
    });
    return true;
  }
}

async function runDispatchDrainTick(): Promise<boolean> {
  const startedIso = new Date().toISOString();
  try {
    const result = await drainPendingTeamDispatch({ cwd, stateDir, logsDir, maxPerTick: dispatchTickMax } as any);
    dispatchDrainRuns += 1;
    lastDispatchDrain = {
      leader_only: safeString(process.env.OMX_TEAM_WORKER || '').trim() === '',
      last_tick_at: startedIso,
      last_result: result,
      last_error: null,
    };
    if (shouldLogDispatchDrainTick(result)) {
      await eventLog({
        type: 'dispatch_drain_tick',
        leader_only: lastDispatchDrain.leader_only,
        dispatch_max_per_tick: dispatchTickMax,
        run_count: dispatchDrainRuns,
        ...(result && typeof result === 'object' ? result as Record<string, unknown> : {}),
      });
    }
    return shouldLogDispatchDrainTick(result);
  } catch (err) {
    dispatchDrainRuns += 1;
    lastDispatchDrain = {
      leader_only: safeString(process.env.OMX_TEAM_WORKER || '').trim() === '',
      last_tick_at: startedIso,
      last_result: null,
      last_error: err instanceof Error ? err.message : safeString(err),
    };
    await eventLog({
      type: 'dispatch_drain_tick',
      leader_only: lastDispatchDrain.leader_only,
      dispatch_max_per_tick: dispatchTickMax,
      run_count: dispatchDrainRuns,
      reason: 'dispatch_drain_failed',
      error: lastDispatchDrain.last_error,
    });
    return true;
  }
}

async function shouldSuppressInteractiveFallbackTicks(): Promise<boolean> {
  const [deepInterviewStateActive, deepInterviewInputLockActive] = await Promise.all([
    isDeepInterviewStateActive(stateDir, undefined),
    isDeepInterviewInputLockActive(stateDir, undefined),
  ]);
  return deepInterviewStateActive || deepInterviewInputLockActive;
}

async function pumpTeamControlPlaneTick(): Promise<CycleActivitySummary> {
  const dispatchActive = await runDispatchDrainTick();
  if (await shouldSuppressInteractiveFallbackTicks()) {
    return { active: dispatchActive, reason: dispatchActive ? 'dispatch_drain' : 'deep_interview_locked' };
  }
  const leaderActive = await runLeaderNudgeTick();
  await runFallbackAutoNudgeTick();
  const autoNudgeActive = lastFallbackAutoNudge.last_reason === 'sent';
  if (dispatchActive) return { active: true, reason: 'dispatch_drain' };
  if (leaderActive) return { active: true, reason: 'leader_nudge' };
  if (autoNudgeActive) return { active: true, reason: 'fallback_auto_nudge' };
  return { active: false, reason: lastFallbackAutoNudge.last_reason || 'control_plane_idle' };
}


async function runWatcherCycle(): Promise<number> {
  await compactNotifyFallbackDeliveries(stateDir).catch(async (error) => {
    await eventLog({ type: 'fallback_notify_claim', reason: 'compaction_io_skip', error: error instanceof Error ? error.message : String(error) });
  });
  let processedRolloutCount = 0;
  if (authorityOnly) {
    const authorityBackoff = await resolveAuthorityPrimaryWatcherHealth();
    lastAuthorityBackoff = authorityBackoff;
    if (authorityBackoff.active) {
      await writeAuthorityBackoffState();
      return processedRolloutCount;
    }
  } else {
    lastAuthorityBackoff = createAuthorityBackoffState('');
  }
  if (!authorityOnly) {
    await ensureTrackedFilesWhenDue();
    processedRolloutCount = await pollFiles();
  }
  const controlPlaneSummary = await pumpTeamControlPlaneTick();
  if (!authorityOnly && !(await shouldSuppressInteractiveFallbackTicks())) {
    await runRalphWatcherBehaviorTick();
  }
  const ralphActive = lastRalphContinueSteer.last_reason === 'sent';
  const summary: CycleActivitySummary = processedRolloutCount > 0
    ? { active: true, reason: 'rollout_event' }
    : controlPlaneSummary.active
      ? controlPlaneSummary
      : ralphActive
        ? { active: true, reason: 'ralph_continue_steer' }
        : { active: false, reason: controlPlaneSummary.reason || lastRalphContinueSteer.last_reason || 'idle' };
  const nextDelayMs = updateAdaptivePollState(summary);
  await writeState({ last_cycle_activity: summary.reason });
  return nextDelayMs;
}

async function tick(): Promise<void> {
  if (stopping) return;
  if (await enforceLifecycleGuards()) return;
  const nextDelayMs = await runWatcherCycle();
  if (await enforceLifecycleGuards()) return;
  setTimeout(() => {
    void tick();
  }, nextDelayMs);
}

function shutdown(signal: string): void {
  void requestShutdown('signal', signal);
}

async function main(): Promise<void> {
  if (process.env.NODE_ENV === 'test' && process.env.OMX_NOTIFY_FALLBACK_TEST_FATAL === '1') {
    throw new Error('test fatal notify fallback failure');
  }
  await mkdir(logsDir, { recursive: true }).catch(() => {});
  await mkdir(stateDir, { recursive: true }).catch(() => {});
  if (!existsSync(notifyScript)) {
    const reason = `notify script missing: ${notifyScript}`;
    await eventLog({ type: 'watcher_error', reason: 'notify_script_missing', notify_script: notifyScript });
    process.stderr.write(`notify-fallback-watcher: ${reason}\n`);
    process.exit(1);
  }

  if (!await registerPidFile()) return;
  await loadPersistedWatcherState();
  if (!(runOnce && authorityOnly)) {
    await eventLog({
      type: 'watcher_start',
      cwd,
      notify_script: notifyScript,
      authority_only: authorityOnly,
      poll_ms: pollMs,
      effective_poll_ms: adaptivePollState.current_ms,
      idle_max_poll_ms: idleMaxPollMs,
      once: runOnce,
      parent_pid: parentPid,
      pid_file: runOnce ? null : pidFilePath,
    });
  }
  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGHUP', () => shutdown('SIGHUP'));

  if (await enforceLifecycleGuards()) return;

  if (runOnce) {
    await runWatcherCycle();
    if (!authorityOnly) {
      await eventLog({ type: 'watcher_once_complete', authority_only: authorityOnly, seen_turns: seenTurnKeys.size });
    }
    process.exit(0);
  }

  await tick();
}

main().catch(async (err) => {
  await mkdir(dirname(logPath), { recursive: true }).catch(() => {});
  const message = err instanceof Error ? err.message : safeString(err);
  await eventLog({
    type: 'watcher_error',
    reason: 'fatal',
    error: message,
  });
  process.stderr.write(`notify-fallback-watcher: fatal: ${message || 'unknown error'}\n`);
  process.exit(1);
});
