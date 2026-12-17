import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtemp, mkdir, readFile, readdir, rm, stat, writeFile } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { describe, it } from 'node:test';
import { fileURLToPath } from 'node:url';
import { isLeaderQuiescent } from '../../scripts/notify-hook/session-idle.js';

const SESSION_ID = 'sess-idle-dedupe';

function buildSessionIdlePlugin(targetPath: string): string {
  return `import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname } from 'node:path';

const TARGET_PATH = ${JSON.stringify(targetPath)};

export async function onHookEvent(event) {
  if (event.event !== 'session-idle') return;
  mkdirSync(dirname(TARGET_PATH), { recursive: true });
  let count = 0;
  try {
    const existing = JSON.parse(readFileSync(TARGET_PATH, 'utf-8'));
    count = Number(existing?.count) || 0;
  } catch {
    count = 0;
  }
  writeFileSync(TARGET_PATH, JSON.stringify({
    count: count + 1,
    last_reason: event.context?.reason || '',
    last_status: event.context?.status || '',
    last_session_name: event.context?.session_name || '',
  }, null, 2));
}
`;
}

async function readJson<T>(path: string): Promise<T> {
  return JSON.parse(await readFile(path, 'utf-8')) as T;
}

function runNotifyHook(
  repoRoot: string,
  cwd: string,
  lastAssistantMessage: string,
  turnId: string,
  envOverrides: Record<string, string> = {},
  payloadSessionId: string|null = SESSION_ID,
  fields: Record<string, unknown> = {},
) {
  const payload = {
    cwd,
    type: 'agent-turn-complete',
    thread_id: 'thread-session-idle',
    turn_id: turnId,
    ...(payloadSessionId === null ? {} : { session_id: payloadSessionId }),
    input_messages: [],
    last_assistant_message: lastAssistantMessage,
    ...fields,
  };

  return spawnSync(process.execPath, ['dist/scripts/notify-hook.js', JSON.stringify(payload)], {
    cwd: repoRoot,
    encoding: 'utf-8',
    env: {
      ...process.env,
      OMX_TEAM_WORKER: '',
      TMUX: '',
      TMUX_PANE: '',
      ...envOverrides,
    },
  });
}

async function withIdleFixture(run: (fixture: {
  cwd: string;
  stateDir: string;
  scope: string;
  nativeThread: string;
  writePointer: (bindNative: boolean) => Promise<void>;
  notify: (turnId: string, fields?: Record<string, unknown>) => void;
  idleCount: () => Promise<number>;
  turnCount: () => Promise<number>;
}) => Promise<void>): Promise<void> {
  const wd = await mkdtemp(join(tmpdir(), 'omx-idle-evidence-repair-'));
  const repoRoot = join(dirname(fileURLToPath(import.meta.url)), '..', '..', '..');
  const stateDir = join(wd, '.omx', 'state');
  const scope = join(stateDir, 'sessions', SESSION_ID);
  const nativeThread = 'native-idle-leader';
  const hooksDir = join(wd, '.omx', 'hooks');
  const idleSink = join(wd, 'idle.json');
  const turnSink = join(wd, 'turn.json');
  try {
    await mkdir(scope, { recursive: true });
    await mkdir(hooksDir);
    await writeFile(join(hooksDir, 'idle.mjs'), buildSessionIdlePlugin(idleSink));
    await writeFile(join(hooksDir, 'turn.mjs'),
      buildSessionIdlePlugin(turnSink).replace("event.event !== 'session-idle'", "event.event !== 'turn-complete'"));
    await run({
      cwd: wd, stateDir, scope, nativeThread,
      writePointer: (bindNative) => writeFile(join(stateDir, 'session.json'), JSON.stringify({
        cwd: wd, session_id: SESSION_ID, ...(bindNative ? { native_session_id: nativeThread } : {}),
      })),
      notify: (turnId, fields) => {
        const result = runNotifyHook(repoRoot, wd, `Distinct completed turn: ${turnId}`, turnId, {
          CODEX_HOME: wd, XDG_STATE_HOME: join(wd, '.debug-state'), OMX_OPENCLAW: '0', OMX_OPENCLAW_COMMAND: '0',
        }, null, { thread_id: nativeThread, ...fields });
        assert.equal(result.status, 0, result.stderr || result.stdout);
      },
      idleCount: async () => existsSync(idleSink) ? (await readJson<{ count: number }>(idleSink)).count : 0,
      turnCount: async () => existsSync(turnSink) ? (await readJson<{ count: number }>(turnSink)).count : 0,
    });
  } finally {
    await rm(wd, { recursive: true, force: true });
  }
}

describe('notify-hook session-idle dedupe', () => {
  it('records the turn ID and exact idle veto without logging turn output or changing delivery decisions', async () => {
    await withIdleFixture(async ({ cwd, writePointer, notify, scope, idleCount }) => {
      await writePointer(true);
      const debugDir = join(cwd, '.debug-state', 'omx');
      await mkdir(debugDir, { recursive: true });
      const marker = join(debugDir, 'notify-debug.enabled');
      const log = join(debugDir, 'notify-debug.jsonl');
      await writeFile(marker, '');

      notify('failed-rollout', { omx_idle_veto: true });
      const modePath = join(scope, 'autopilot-state.json');
      await writeFile(modePath, JSON.stringify({ mode: 'autopilot', active: true, run_outcome: 'continue', session_id: SESSION_ID }));
      notify('active-work');
      await rm(modePath);
      notify('final');
      notify('final');
      assert.equal(await idleCount(), 1);

      const raw = await readFile(log, 'utf8');
      const skips = raw.trim().split('\n').map(line => JSON.parse(line)).filter(row => row.stage === 'skipped');
      assert.deepEqual(skips.map(row => [row.turn_id, row.reason]), [
        ['failed-rollout', 'completion_vetoed'],
        ['active-work', 'workflow_work_or_invalid_state'],
        ['final', 'notifications_disabled'],
        ['final', 'duplicate_turn'],
      ]);
      assert.ok(skips.every(row => row.session_id === SESSION_ID));
      assert.doesNotMatch(raw, /Distinct completed turn/);
      await rm(marker);
      notify('trace-off');
      assert.equal(await idleCount(), 2);
      assert.equal(await readFile(log, 'utf8'), raw);
    });
  });

  for (const [mode, input] of [
    ['ralplan', 'consensus plan for acceptance checks'],
    ['deep-interview', '[omx question answered] yes'],
    ['deep-interview', 'thanks'],
  ]) {
    it(`notifies idle after a closed ${mode} turn with "${input}" despite the stale skill projection`, async () => {
      await withIdleFixture(async ({ writePointer, notify, scope, nativeThread, idleCount, turnCount }) => {
        await writePointer(true);
        const turnId = 'same-completed-turn';
        const completed = JSON.stringify({
          mode, active: false, current_phase: 'complete', session_id: SESSION_ID,
          thread_id: nativeThread, turn_id: turnId, completed_at: '2026-12-17T00:00:00Z',
        });
        const modePath = join(scope, `${mode}-state.json`);
        await writeFile(modePath, completed);
        await writeFile(join(scope, 'skill-active-state.json'), JSON.stringify({
          version: 1, skill: mode, keyword: `$${mode}`, active: true, phase: 'reviewing',
          session_id: SESSION_ID, thread_id: nativeThread, turn_id: turnId,
          active_skills: [{ skill: mode, active: true, phase: 'reviewing', session_id: SESSION_ID }],
        }));
        const fields = { input_messages: [input], last_assistant_message: 'Review evidence is available.' };
        notify(turnId, fields);
        notify(turnId, fields);
        assert.equal(await readFile(modePath, 'utf8'), completed);
        assert.equal(await turnCount(), 1);
        assert.equal(await idleCount(), 1);

        await writeFile(modePath, JSON.stringify({ mode, active: true, current_phase: 'planning',
          session_id: SESSION_ID, thread_id: nativeThread, turn_id: 'genuine-active-turn' }));
        notify('genuine-active-turn');
        assert.equal(await turnCount(), 2);
        assert.equal(await idleCount(), 1, 'actual active work must still veto idle');
      });
    });
  }

  it('keeps the newest ordered turn through C → stale A → stale B without losing turn bookkeeping', async () => {
    await withIdleFixture(async ({ writePointer, notify, stateDir, nativeThread, idleCount, turnCount }) => {
      await writePointer(true);
      const ordered = (day: string) => `018f5000-000${day}-7000-8000-000000000000`;
      for (const turn of ['3', '1', '2']) notify(ordered(turn));
      assert.equal(await idleCount(), 1);
      assert.equal(await turnCount(), 3);
      const tracking = await readJson<{ sessions: Record<string, { threads: Record<string, { last_turn_id: string }> }> }>(join(stateDir, 'subagent-tracking.json'));
      assert.equal(tracking.sessions[SESSION_ID].threads[nativeThread].last_turn_id, ordered('3'));
      notify(ordered('4'));
      assert.equal(await idleCount(), 2);
    });
  });

  it('does not let a pre-bind watcher or legacy descriptive alias displace the verified native leader', async () => {
    await withIdleFixture(async ({ writePointer, notify, stateDir, nativeThread, idleCount, turnCount }) => {
      await writePointer(false);
      const path = join(stateDir, 'subagent-tracking.json');
      const stamp = new Date().toISOString();
      const descriptive = (thread_id: string, kind: 'leader' | 'subagent') => ({
        thread_id, kind, first_seen_at: stamp, last_seen_at: stamp, turn_count: 1,
      });
      notify('first-child', { thread_id: 'unbound-child', source: 'notify-fallback-watcher',
        input_messages: ['[notify-fallback] synthesized from rollout task_complete'] });
      const prebind = existsSync(path) ? await readJson<{ sessions: Record<string, { leader_thread_id?: string }> }>(path) : null;
      assert.equal(prebind?.sessions[SESSION_ID]?.leader_thread_id, undefined);
      assert.equal(await idleCount(), 0);
      await writeFile(path, JSON.stringify({ schemaVersion: 1, sessions: { [SESSION_ID]: {
        session_id: SESSION_ID, updated_at: stamp, leader_thread_id: 'unbound-child',
        threads: {
          'unbound-child': descriptive('unbound-child', 'leader'),
          [nativeThread]: descriptive(nativeThread, 'subagent'),
        },
      } } }));
      await writePointer(true);
      notify('real-leader');
      assert.equal(await idleCount(), 1);
      assert.equal(await turnCount(), 2);
      await writeFile(path, JSON.stringify({ schemaVersion: 1, sessions: { [SESSION_ID]: {
        session_id: SESSION_ID, updated_at: stamp, leader_thread_id: 'unbound-child',
        threads: {
          'unbound-child': descriptive('unbound-child', 'leader'),
          [nativeThread]: { ...descriptive(nativeThread, 'leader'), provenance_kind: 'native_subagent', native_started_at: stamp },
        },
      } } }));
      notify('native-binding-conflict');
      assert.equal(await idleCount(), 1, 'a genuine native child survives a conflicting leader observation');
    });
  });

  it('vetoes only idle for malformed questions, unknown statuses and contradictory workflow values', async () => {
    await withIdleFixture(async ({ writePointer, notify, scope, idleCount, turnCount }) => {
      await writePointer(true);
      const questions = join(scope, 'questions');
      await mkdir(questions);
      const question = join(questions, 'question-corrupt.json');
      await writeFile(question, '{broken JSON');
      notify('corrupt');
      await writeFile(question, JSON.stringify({ kind: 'omx.question/v1', question_id: 'question-corrupt',
        session_id: SESSION_ID, question: 'ambiguous terminal status', created_at: new Date().toISOString(),
        updated_at: new Date().toISOString(), status: 'unknown' }));
      notify('unknown');
      await rm(question);
      await writeFile(join(scope, 'autopilot-state.json'), JSON.stringify({
        mode: 'autopilot', active: false, run_outcome: 'continue', session_id: SESSION_ID,
      }));
      notify('contradictory');
      assert.equal(await idleCount(), 0);
      assert.equal(await turnCount(), 3);
      await rm(join(scope, 'autopilot-state.json'));
      notify('valid');
      assert.equal(await idleCount(), 1);
    });
  });

  it('does not reopen a native-closed child or create a foreign child from a bare completion', async () => {
    await withIdleFixture(async ({ writePointer, notify, stateDir, nativeThread, idleCount, turnCount }) => {
      await writePointer(true);
      const path = join(stateDir, 'subagent-tracking.json');
      const stamp = new Date().toISOString();
      const child = 'known-native-child';
      const base = { thread_id: child, first_seen_at: stamp, last_seen_at: stamp, kind: 'subagent', turn_count: 1,
        provenance_kind: 'native_subagent' };
      const seed = (active: boolean) => writeFile(path, JSON.stringify({ schemaVersion: 1, sessions: { [SESSION_ID]: {
        session_id: SESSION_ID, updated_at: stamp, leader_thread_id: nativeThread, threads: { [child]: {
          ...base, ...(active ? { status: 'available', last_turn_id: 'later-child-turn' }
            : { completed_at: stamp, status: 'closed', completion_source: 'native_stop_event', last_completed_turn_id: 'same-child-turn', last_turn_id: 'same-child-turn' }),
        } },
      } } }));
      await seed(false);
      notify('same-child-turn', { thread_id: child });
      notify('foreign-turn', { thread_id: 'unrecognized-side-thread' });
      notify('leader-final');
      assert.equal(await idleCount(), 1);
      assert.equal(await turnCount(), 3);
      const tracking = await readJson<{ sessions: Record<string, { threads: Record<string, { status?: string }> }> }>(path);
      assert.equal(tracking.sessions[SESSION_ID].threads[child].status, 'closed');
      assert.equal(tracking.sessions[SESSION_ID].threads['unrecognized-side-thread'], undefined);
      await seed(true);
      notify('leader-while-child-active');
      assert.equal(await idleCount(), 1, 'verified active child still vetoes idle');
    });
  });

  it('checks foreign Team ownership without recovering its membership journal or mutating metadata', async () => {
    await withIdleFixture(async ({ cwd, stateDir, nativeThread }) => {
      const teamDir = join(stateDir, 'team', 'foreign-notification');
      const tasks = join(teamDir, 'tasks');
      await mkdir(tasks, { recursive: true });
      const config = join(teamDir, 'config.json');
      const manifest = join(teamDir, 'manifest.v2.json');
      const phase = join(teamDir, 'phase.json');
      const journal = join(teamDir, '.membership-task-transaction.json');
      const stamp = new Date().toISOString();
      const fixtures = {
        [config]: '{"current":"foreign config bytes"}',
        [manifest]: JSON.stringify({
          schema_version: 2, name: 'foreign-notification', task: 'fixture',
          leader: { session_id: 'foreign-session' }, tmux_session: 'foreign',
          policy: {}, permissions_snapshot: {}, worker_count: 0, workers: [], next_task_id: 1,
          leader_pane_id: null, hud_pane_id: null, resize_hook_name: null, resize_hook_target: null, created_at: stamp,
        }),
        [phase]: JSON.stringify({ current_phase: 'team-exec', updated_at: stamp }),
        [journal]: JSON.stringify({ schemaVersion: 1, phase: 'prepared', files: [
          { path: config, oldBytes: '{"old":"foreign config bytes"}', newBytes: '{"new":"foreign config bytes"}' },
        ] }),
      };
      for (const [path, bytes] of Object.entries(fixtures)) await writeFile(path, bytes);
      const files = [teamDir, ...Object.keys(fixtures)];
      const metadata = async () => Promise.all(files.map(async (path) => {
        const { ino, mode, size, mtimeMs, ctimeMs } = await stat(path);
        return { ino, mode, size, mtimeMs, ctimeMs };
      }));
      const metadataBefore = await metadata();
      const entriesBefore = await readdir(teamDir);
      assert.equal(await isLeaderQuiescent({
        cwd, stateDir,
        scope: { targetSessionId: SESSION_ID, ownerCodexSessionId: nativeThread, allowedStorageSessionIds: [SESSION_ID] },
        candidate: { sessionId: SESSION_ID, nativeLeaderId: nativeThread, threadId: nativeThread, turnId: 'actual-turn',
          source: '', rolloutCompletion: false },
      }), true);
      for (const [path, bytes] of Object.entries(fixtures)) assert.equal(await readFile(path, 'utf-8'), bytes);
      assert.deepEqual(await metadata(), metadataBefore);
      assert.deepEqual(await readdir(teamDir), entriesBefore);
    });
  });

  it('keeps both idle channels quiet while a matching leader workflow can continue', async () => {
    const wd = await mkdtemp(join(tmpdir(), 'omx-notify-idle-continuation-'));
    const repoRoot = join(dirname(fileURLToPath(import.meta.url)), '..', '..', '..');
    try {
      const stateDir = join(wd, '.omx', 'state');
      const scope = join(stateDir, 'sessions', SESSION_ID);
      const threadId = 'thread-session-idle';
      const hooksDir = join(wd, '.omx', 'hooks');
      const pluginSink = join(wd, 'hook.json');
      const turnSink = join(wd, 'turn-complete.json');
      const providerSink = join(wd, 'provider.txt');
      await mkdir(scope, { recursive: true });
      await mkdir(hooksDir);
      await writeFile(join(stateDir, 'session.json'), JSON.stringify({ session_id: SESSION_ID, native_session_id: threadId, cwd: wd }));
      await writeFile(join(hooksDir, 'idle-counter.mjs'), buildSessionIdlePlugin(pluginSink));
      await writeFile(join(hooksDir, 'turn-counter.mjs'),
        buildSessionIdlePlugin(turnSink).replace("event.event !== 'session-idle'", "event.event !== 'turn-complete'"));
      await writeFile(join(wd, '.omx-config.json'), JSON.stringify({
        notifications: {
          enabled: true, verbosity: 'agent', custom_cli_command: {
            enabled: true, events: ['session-idle'], instruction: '{{event}}',
            command: `:; printf %s {{instruction}} >> '${providerSink}'`,
          },
        },
      }));
      const env = { CODEX_HOME: wd, OMX_OPENCLAW: '1', OMX_OPENCLAW_COMMAND: '1' };
      const modeFile = join(scope, 'autopilot-state.json');
      const writeMode = (fields: object) => writeFile(modeFile, JSON.stringify({
        mode: 'autopilot', session_id: SESSION_ID, owner_codex_session_id: threadId, ...fields,
      }));
      const run = (turnId: string, fields: object = {}) => {
        const result = runNotifyHook(repoRoot, wd, 'The current step finished.', turnId, env, null, {
          'thread-id': threadId, 'turn-id': turnId, ...fields,
        });
        assert.equal(result.status, 0, result.stderr || result.stdout);
      };

      await writeMode({ active: true, current_phase: 'ultragoal', run_outcome: 'continue' });
      run('workflow-turn');
      assert.equal(existsSync(pluginSink), false, 'extensions must not observe a false idle');
      assert.equal(existsSync(providerSink), false, 'notification provider must not observe a false idle');
      assert.equal(existsSync(join(scope, 'session-idle-hook-state.json')), false);
      assert.equal((await readJson<{ count: number }>(turnSink)).count, 1);

      await writeMode({ active: true, current_phase: 'waiting-for-user', run_outcome: 'blocked_on_user' });
      const queue = join(scope, 'exec-followups.json');
      await writeFile(queue, '{corrupt');
      run('unknown-queue-turn');
      assert.equal(await readFile(queue, 'utf-8'), '{corrupt', 'an idle probe must not repair the queue');
      const record = { session_id: SESSION_ID };
      await writeFile(queue, JSON.stringify({ session_id: SESSION_ID, records: [record] }));
      run('queued-exec-turn');
      await writeFile(queue, JSON.stringify({ session_id: SESSION_ID, records: [{ ...record, delivered_at: new Date().toISOString() }] }));
      run('child-turn', {
        'thread-id': 'native-child', source: 'notify-fallback-watcher',
        'input-messages': ['[notify-fallback] synthesized from rollout task_complete'],
      });
      run('watcher-stall', { source: 'notify-fallback-watcher-stall' });
      assert.equal(existsSync(pluginSink), false);
      assert.equal(existsSync(providerSink), false);
      run('blocked-turn');
      assert.equal((await readJson<{ count: number }>(pluginSink)).count, 1);
      assert.equal(await readFile(providerSink, 'utf-8'), 'session-idle');
    } finally {
      await rm(wd, { recursive: true, force: true });
    }
  });

  it('suppresses repeated unchanged post_turn_idle_notification hook events once the first hook dispatch succeeds', async () => {
    const wd = await mkdtemp(join(tmpdir(), 'omx-notify-idle-dedupe-'));
    const repoRoot = join(dirname(fileURLToPath(import.meta.url)), '..', '..', '..');

    try {
      const stateDir = join(wd, '.omx', 'state');
      const hooksDir = join(wd, '.omx', 'hooks');
      const pluginStatePath = join(wd, '.omx', 'plugin-state', 'session-idle.json');
      const hookStatePath = join(stateDir, 'sessions', SESSION_ID, 'session-idle-hook-state.json');

      await mkdir(stateDir, { recursive: true });
      await mkdir(hooksDir, { recursive: true });
      await writeFile(join(stateDir, 'session.json'), JSON.stringify({ session_id: SESSION_ID, cwd: wd }, null, 2));
      await writeFile(join(hooksDir, 'session-idle-counter.mjs'), buildSessionIdlePlugin(pluginStatePath), 'utf-8');

      const first = runNotifyHook(repoRoot, wd, 'Waiting for your next instruction.', 'turn-idle-1');
      assert.equal(first.status, 0, first.stderr || first.stdout);

      const second = runNotifyHook(repoRoot, wd, 'Waiting for your next instruction.', 'turn-idle-2');
      assert.equal(second.status, 0, second.stderr || second.stdout);

      const pluginState = await readJson<{ count: number; last_reason: string; last_status: string }>(pluginStatePath);
      assert.equal(pluginState.count, 1);
      assert.equal(pluginState.last_reason, 'post_turn_idle_notification');
      assert.equal(pluginState.last_status, 'blocked');
      assert.equal(existsSync(hookStatePath), true);
    } finally {
      await rm(wd, { recursive: true, force: true });
    }
  });

  it('re-emits session-idle hook events when the idle fingerprint meaningfully changes', async () => {
    const wd = await mkdtemp(join(tmpdir(), 'omx-notify-idle-dedupe-change-'));
    const repoRoot = join(dirname(fileURLToPath(import.meta.url)), '..', '..', '..');

    try {
      const stateDir = join(wd, '.omx', 'state');
      const hooksDir = join(wd, '.omx', 'hooks');
      const pluginStatePath = join(wd, '.omx', 'plugin-state', 'session-idle.json');

      await mkdir(stateDir, { recursive: true });
      await mkdir(hooksDir, { recursive: true });
      await writeFile(join(stateDir, 'session.json'), JSON.stringify({ session_id: SESSION_ID, cwd: wd }, null, 2));
      await writeFile(join(hooksDir, 'session-idle-counter.mjs'), buildSessionIdlePlugin(pluginStatePath), 'utf-8');

      const first = runNotifyHook(repoRoot, wd, 'Waiting on review.', 'turn-idle-3');
      assert.equal(first.status, 0, first.stderr || first.stdout);

      const second = runNotifyHook(repoRoot, wd, 'Waiting on user input.', 'turn-idle-4');
      assert.equal(second.status, 0, second.stderr || second.stdout);

      const pluginState = await readJson<{ count: number }>(pluginStatePath);
      assert.equal(pluginState.count, 2);
    } finally {
      await rm(wd, { recursive: true, force: true });
    }
  });


  it('writes session-idle hook state into the fork session scope when OMX_SESSION_ID targets a fork', async () => {
    const wd = await mkdtemp(join(tmpdir(), 'omx-notify-idle-fork-scope-'));
    const repoRoot = join(dirname(fileURLToPath(import.meta.url)), '..', '..', '..');

    try {
      const stateDir = join(wd, '.omx', 'state');
      const hooksDir = join(wd, '.omx', 'hooks');
      const pluginStatePath = join(wd, '.omx', 'plugin-state', 'session-idle.json');
      const canonicalSessionId = 'sess-canonical';
      const forkSessionId = 'sess-fork';

      await mkdir(join(stateDir, 'sessions', forkSessionId), { recursive: true });
      const canonicalScope = join(stateDir, 'sessions', canonicalSessionId);
      await mkdir(canonicalScope);
      await writeFile(join(canonicalScope, 'autopilot-state.json'), JSON.stringify({
        active: true, current_phase: 'ultragoal', session_id: canonicalSessionId, run_outcome: 'continue',
      }));
      await mkdir(hooksDir, { recursive: true });
      await writeFile(join(stateDir, 'session.json'), JSON.stringify({ session_id: canonicalSessionId, cwd: wd }, null, 2));
      await writeFile(join(hooksDir, 'session-idle-counter.mjs'), buildSessionIdlePlugin(pluginStatePath), 'utf-8');

      const result = runNotifyHook(repoRoot, wd, 'Waiting on forked review.', 'turn-idle-fork', {
        OMX_SESSION_ID: forkSessionId,
      }, canonicalSessionId);
      assert.equal(result.status, 0, result.stderr || result.stdout);

      assert.equal(existsSync(join(stateDir, 'sessions', forkSessionId, 'session-idle-hook-state.json')), true);
      assert.equal(existsSync(join(stateDir, 'sessions', canonicalSessionId, 'session-idle-hook-state.json')), false);
      const pluginState = await readJson<{ count: number }>(pluginStatePath);
      assert.equal(pluginState.count, 1);
    } finally {
      await rm(wd, { recursive: true, force: true });
    }
  });

  it('keeps post_turn_idle_notification hook dedupe active even when lifecycle cooldown is disabled', async () => {
    const wd = await mkdtemp(join(tmpdir(), 'omx-notify-idle-dedupe-zero-cooldown-'));
    const repoRoot = join(dirname(fileURLToPath(import.meta.url)), '..', '..', '..');

    try {
      const stateDir = join(wd, '.omx', 'state');
      const hooksDir = join(wd, '.omx', 'hooks');
      const pluginStatePath = join(wd, '.omx', 'plugin-state', 'session-idle.json');

      await mkdir(stateDir, { recursive: true });
      await mkdir(hooksDir, { recursive: true });
      await writeFile(join(stateDir, 'session.json'), JSON.stringify({ session_id: SESSION_ID, cwd: wd }, null, 2));
      await writeFile(join(hooksDir, 'session-idle-counter.mjs'), buildSessionIdlePlugin(pluginStatePath), 'utf-8');

      const first = runNotifyHook(repoRoot, wd, 'Waiting for your next instruction.', 'turn-idle-5', {
        OMX_IDLE_COOLDOWN_SECONDS: '0',
      });
      assert.equal(first.status, 0, first.stderr || first.stdout);

      const second = runNotifyHook(repoRoot, wd, 'Waiting for your next instruction.', 'turn-idle-6', {
        OMX_IDLE_COOLDOWN_SECONDS: '0',
      });
      assert.equal(second.status, 0, second.stderr || second.stdout);

      const pluginState = await readJson<{ count: number; last_reason: string }>(pluginStatePath);
      assert.equal(pluginState.count, 1);
      assert.equal(pluginState.last_reason, 'post_turn_idle_notification');
    } finally {
      await rm(wd, { recursive: true, force: true });
    }
  });
});
