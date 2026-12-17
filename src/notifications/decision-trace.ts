import { randomBytes } from 'node:crypto';
import { closeSync, constants, fchmodSync, fstatSync, lstatSync, openSync, writeSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';

type NotificationTraceEvent = 'ask-user-question' | 'session-idle';
type NotificationTraceStage = 'candidate' | 'skipped' | 'dispatch' | 'handoff' | 'result';

export type NotificationTraceReason =
  | 'question_policy_blocked' | 'autopilot_wait_blocked' | 'question_not_prompting' | 'question_renderer_failed'
  | 'worker_scope_unverified' | 'team_worker' | 'session_scope_rejected' | 'child_turn' | 'duplicate_turn'
  | 'session_scope_missing' | 'completion_vetoed' | 'completion_type_not_eligible' | 'completion_source_not_eligible'
  | 'tracking_unavailable' | 'not_leader_turn' | 'superseded_turn' | 'continuation_scheduled'
  | 'workflow_work_or_invalid_state' | 'pending_exec' | 'active_team' | 'pending_question' | 'active_child' | 'scoped_state_unavailable'
  | 'idle_cooldown_or_duplicate' | 'lifecycle_unavailable' | 'lifecycle_error' | 'notifications_disabled'
  | 'verbosity_gate' | 'event_or_transport_disabled' | 'lifecycle_deduplicated'
  | 'openclaw_disabled' | 'openclaw_excluded' | 'openclaw_unavailable' | 'no_openclaw_gateway'
  | 'command_disabled' | 'command_gateway' | 'http_gateway' | 'gateway_succeeded' | 'gateway_failed';

type TraceIds = { sessionId?: string; questionId?: string; turnId?: string };
export type NotificationDecisionTrace = TraceIds & {
  readonly event: NotificationTraceEvent;
  readonly id: string;
};

function debugDirectory(): string {
  return join(process.env.XDG_STATE_HOME || join(homedir(), '.local', 'state'), 'omx');
}

function traceEnabled(directory: string): boolean {
  return lstatSync(join(directory, 'notify-debug.enabled'), { throwIfNoEntry: false })?.isFile() ?? false;
}

function safeId(value: string | undefined): string | undefined {
  return value && /^[A-Za-z0-9_.-]{1,160}$/.test(value) ? value : undefined;
}

export function startNotificationDecisionTrace(event: string, ids: TraceIds): NotificationDecisionTrace | undefined {
  if (event !== 'ask-user-question' && event !== 'session-idle') return undefined;
  try {
    if (!traceEnabled(debugDirectory())) return undefined;
    const trace: NotificationDecisionTrace = { ...ids, event, id: `OMX-${randomBytes(5).toString('hex').toUpperCase()}` };
    recordNotificationDecision(trace, 'candidate');
    return trace;
  } catch {
    // Diagnostics must not prevent notifications.
    return undefined;
  }
}

export function recordNotificationDecision(
  trace: NotificationDecisionTrace | undefined,
  stage: NotificationTraceStage,
  reason?: NotificationTraceReason,
): void {
  if (!trace) return;
  try {
    const directory = debugDirectory();
    if (!traceEnabled(directory)) return;
    const fd = openSync(join(directory, 'notify-debug.jsonl'),
      constants.O_WRONLY | constants.O_CREAT | constants.O_APPEND | constants.O_NOFOLLOW | constants.O_NONBLOCK, 0o600);
    try {
      const info = fstatSync(fd);
      if (!info.isFile()) return;
      if ((info.mode & 0o777) !== 0o600) fchmodSync(fd, 0o600);
      writeSync(fd, `${JSON.stringify({
        time: new Date().toISOString(),
        event: trace.event,
        stage,
        reason,
        trace_id: trace.id,
        session_id: safeId(trace.sessionId),
        question_id: safeId(trace.questionId),
        turn_id: safeId(trace.turnId),
      })}\n`);
    } finally {
      closeSync(fd);
    }
  } catch {
    // Missing or unwritable debug state does not affect delivery.
  }
}

export function notificationTraceIdForCommand(trace: NotificationDecisionTrace | undefined): string | undefined {
  try {
    return trace && traceEnabled(debugDirectory()) ? trace.id : undefined;
  } catch {
    return undefined;
  }
}
