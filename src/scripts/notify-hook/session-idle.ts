import { readFile } from 'fs/promises';
import { hasPendingExecFollowup } from '../../exec/followup.js';
import {
  compatibilityRunOutcomeFromTerminalLifecycleOutcome, inferRunOutcome, isNonTerminalRunOutcome,
  normalizeRunOutcome, normalizeTerminalLifecycleOutcome,
} from '../../runtime/run-outcome.js';
import { hasOpenQuestionForIdle } from '../../question/state.js';
import type { NotificationTraceReason } from '../../notifications/decision-trace.js';
import { TRACKED_WORKFLOW_MODES } from '../../state/workflow-transition.js';
import {
  classifyNotifyLeaderObservation,
  isOlderOrderedCodexTurn,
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
  const { threadId, turnId, source, rolloutCompletion } = candidate;
  return Boolean(threadId && turnId && (!source || rolloutCompletion)
    && classifyNotifyLeaderObservation(tracking, candidate));
}

export function observedNewerLeaderTurn(candidate: IdleCandidate, tracking: SubagentTrackingState): boolean {
  return isOlderOrderedCodexTurn(candidate.turnId, tracking.sessions[candidate.sessionId]?.threads[candidate.threadId]?.last_turn_id);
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
  return modes.some((mode, i) => {
    if (!mode) return false;
    if (typeof mode.active !== 'boolean' || (mode.mode !== undefined && mode.mode !== TRACKED_WORKFLOW_MODES[i])
      || (mode.session_id !== undefined && mode.session_id !== scope.targetSessionId)
      || (mode.current_phase !== undefined && (typeof mode.current_phase !== 'string' || !mode.current_phase.trim()))) return true;
    const runOutcome = normalizeRunOutcome(mode.run_outcome).outcome;
    if (mode.run_outcome !== undefined && !runOutcome) return true;
    const terminalOutcomes = new Set<ReturnType<typeof inferRunOutcome>>();
    for (const field of ['lifecycle_outcome', 'terminal_outcome'] as const) {
      if (mode[field] === undefined) continue;
      const value = normalizeTerminalLifecycleOutcome(mode[field]).outcome;
      if (!value) return true;
      terminalOutcomes.add(compatibilityRunOutcomeFromTerminalLifecycleOutcome(value));
    }
    const terminalPhase = normalizeTerminalLifecycleOutcome(mode.current_phase).outcome;
    if (terminalPhase) terminalOutcomes.add(compatibilityRunOutcomeFromTerminalLifecycleOutcome(terminalPhase));
    if (runOutcome && terminalOutcomes.size && !terminalOutcomes.has(runOutcome)) return true;
    if (terminalOutcomes.size > 1) return true;
    return mode.active ? inferRunOutcome(mode) !== 'blocked_on_user' : isNonTerminalRunOutcome(runOutcome);
  });
}

export async function isLeaderQuiescent({
  cwd, stateDir, scope, candidate,
}: {
  cwd: string;
  stateDir: string;
  scope: NotifyStateScope;
  candidate: IdleCandidate;
}, onSkip?: (reason: NotificationTraceReason) => void): Promise<boolean> {
  let reason: NotificationTraceReason | undefined;
  try {
    const [activeMode, queuedExec, teams, questions] = await Promise.all([
      hasActiveModeWork(stateDir, scope),
      hasPendingExecFollowup(cwd, scope.targetSessionId),
      listNotifyCanonicalActiveTeams(cwd, scope.targetSessionId, { readOnly: true }),
      hasOpenQuestionForIdle(cwd, scope.targetSessionId),
    ]);
    // The mode probe also fails closed on malformed or contradictory records.
    if (activeMode) reason = 'workflow_work_or_invalid_state';
    else if (queuedExec) reason = 'pending_exec';
    else if (teams.length) reason = 'active_team';
    else if (questions) reason = 'pending_question';
    else {
      const tracking = await readSubagentTrackingStateStrict(cwd);
      if (!tracking.ok) reason = 'tracking_unavailable';
      else if (!isLeaderIdleCandidate(candidate, tracking.state)) reason = 'not_leader_turn';
      else if (observedNewerLeaderTurn(candidate, tracking.state)) reason = 'superseded_turn';
      else if (summarizeSubagentSession(tracking.state, scope.targetSessionId)?.activeSubagentThreadIds.length) {
        reason = 'active_child';
      }
    }
  } catch {
    // An unreadable scoped record is not evidence of quiescence.
    reason = 'scoped_state_unavailable';
  }
  if (reason) onSkip?.(reason);
  return reason === undefined;
}
