export const QUEUED_QUESTION_NOTIFY_TYPE = 'queued-user-input-question';
export const ASYNC_QUESTION_TOOL = 'request_user_input_async';

const MAX_PENDING_QUESTIONS = 32;
const callIdPattern = /^[A-Za-z0-9_-]{1,128}$/;

type PendingQuestion = { question: string; timestampMs: number };
export type PendingQueuedQuestions = Map<string, PendingQuestion>;

function asObject(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function parseArguments(value: unknown): Record<string, unknown> | undefined {
  if (typeof value !== 'string' || Buffer.byteLength(value) > 32_768) return undefined;
  try {
    return asObject(JSON.parse(value));
  } catch {
    return undefined;
  }
}

// Codex records the queued request and its acceptance as separate response
// items. A plain queued user message, a rejected request, and an unfinished
// tool call do not prove a question was presented to the user.
export function observeQueuedQuestion(
  pending: PendingQueuedQuestions,
  payload: Record<string, unknown>,
  timestampMs: number,
  oldestAcceptedMs: number,
  newestAcceptedMs: number,
): { callId: string; question: string } | undefined {
  const callId = payload.call_id;
  if (typeof callId !== 'string' || !callIdPattern.test(callId)) return undefined;
  const fresh = Number.isFinite(timestampMs) && timestampMs >= oldestAcceptedMs && timestampMs <= newestAcceptedMs;
  if (payload.type === 'function_call_output') {
    const request = pending.get(callId);
    if (!request) return undefined;
    pending.delete(callId);
    return fresh && request.timestampMs <= timestampMs && parseArguments(payload.output)?.accepted === true
      ? { callId, question: request.question }
      : undefined;
  }
  if (payload.type !== 'function_call' || payload.name !== ASYNC_QUESTION_TOOL || !fresh) return undefined;
  const questions = parseArguments(payload.arguments)?.questions;
  if (!Array.isArray(questions)) return undefined;
  const question = questions.slice(0, 3).map((item) => {
    const title = asObject(item)?.title;
    return typeof title === 'string' ? title.replace(/\s+/g, ' ').trim().slice(0, 300) : '';
  }).filter(Boolean).join(' / ');
  if (!question) return undefined;
  if (pending.size >= MAX_PENDING_QUESTIONS && !pending.has(callId)) {
    const oldest = pending.keys().next().value;
    if (oldest !== undefined) pending.delete(oldest);
  }
  pending.set(callId, { question, timestampMs });
  return undefined;
}
