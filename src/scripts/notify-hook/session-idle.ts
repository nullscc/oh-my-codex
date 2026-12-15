import { readFile } from 'fs/promises';
import { hasPendingExecFollowup } from '../../exec/followup.js';
import { inferRunOutcome } from '../../runtime/run-outcome.js';
import { listQuestionRecords } from '../../question/state.js';
import { TRACKED_WORKFLOW_MODES } from '../../state/workflow-transition.js';
import {
  hasLeaderSubagentCollision,
  readSubagentTrackingStateStrict,
  summarizeSubagentSession,
  type SubagentTrackingState,
} from '../../subagents/tracker.js';
import { listNotifyCanonicalActiveTeams } from './active-team.js';
import { getScopedStatePathAtScope, type NotifyStateScope } from './state-io.js';

interface IdleCandidate {
  sessionId: string;
  nativeLeaderId?: string;
  threadId: string;
  turnId: string;
  source: string;
  rolloutCompletion: boolean;
}

export function isLeaderIdleCandidate(
  candidate: IdleCandidate,
  tracking: SubagentTrackingState,
): boolean {
  const { sessionId, nativeLeaderId, threadId, turnId, source, rolloutCompletion } = candidate;
  if (!threadId || !turnId || (source && !rolloutCompletion)) return false;
  if (hasLeaderSubagentCollision(tracking, threadId)) return false;
  const trackedLeader = tracking.sessions[sessionId]?.leader_thread_id;
  if (nativeLeaderId && threadId !== nativeLeaderId) return false;
  if (trackedLeader && threadId !== trackedLeader) return false;
  // Watcher payloads reuse the current session pointer even for child rollout
  // files. Do not trust a tracker leader inferred from an earlier notification.
  return !rolloutCompletion || threadId === nativeLeaderId;
}

function newerOrderedTurn(candidate: string, observed?: string): boolean {
  // Codex uses time-ordered UUIDv7 IDs. Other turn identifiers have no useful
  // ordering (the same identifiers also appear in legacy test/compat payloads).
  const v7 = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
  return Boolean(observed && v7.test(candidate) && v7.test(observed)
    && observed.slice(0, 13).toLowerCase() > candidate.slice(0, 13).toLowerCase());
}

export function observedNewerLeaderTurn(candidate: IdleCandidate, tracking: SubagentTrackingState): boolean {
  return newerOrderedTurn(candidate.turnId, tracking.sessions[candidate.sessionId]?.threads[candidate.threadId]?.last_turn_id);
}

async function readScopedObject(stateDir: string, filename: string, scope: NotifyStateScope): Promise<Record<string, unknown> | null> {
  const path = await getScopedStatePathAtScope(stateDir, filename, scope);
  try {
    const value: unknown = JSON.parse(await readFile(path, 'utf-8'));
    if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('invalid idle state');
    return value as Record<string, unknown>;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return null;
    throw error;
  }
}

async function hasActiveModeWork(stateDir: string, scope: NotifyStateScope): Promise<boolean> {
  const modes = await Promise.all(TRACKED_WORKFLOW_MODES.map((mode) => readScopedObject(stateDir, `${mode}-state.json`, scope)));
  return modes.some((mode) => mode?.active === true && inferRunOutcome(mode) !== 'blocked_on_user');
}

export async function isLeaderQuiescent({
  cwd, stateDir, scope, candidate,
}: {
  cwd: string;
  stateDir: string;
  scope: NotifyStateScope;
  candidate: IdleCandidate;
}): Promise<boolean> {
  try {
    const [activeMode, queuedExec, teams, questions] = await Promise.all([
      hasActiveModeWork(stateDir, scope),
      hasPendingExecFollowup(cwd, scope.targetSessionId),
      listNotifyCanonicalActiveTeams(cwd, scope.targetSessionId),
      listQuestionRecords(cwd, { sessionId: scope.targetSessionId, status: 'open', limit: 1 }),
    ]);
    if (activeMode || queuedExec || teams.length || questions.length) return false;
    const tracking = await readSubagentTrackingStateStrict(cwd);
    return tracking.ok
      && isLeaderIdleCandidate(candidate, tracking.state)
      && !observedNewerLeaderTurn(candidate, tracking.state)
      && !summarizeSubagentSession(tracking.state, scope.targetSessionId)?.activeSubagentThreadIds.length;
  } catch {
    // An unreadable scoped record is not evidence of quiescence.
    return false;
  }
}
