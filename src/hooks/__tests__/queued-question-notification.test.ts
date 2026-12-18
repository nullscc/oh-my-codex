import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { appendFile, mkdtemp, mkdir, readFile, rename, rm, utimes, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { it } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

const watcher = fileURLToPath(new URL('../../scripts/notify-fallback-watcher.js', import.meta.url));
const hook = fileURLToPath(new URL('../../scripts/notify-hook.js', import.meta.url));

async function waitFor(predicate: () => Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 5000;
  while (!(await predicate())) {
    if (Date.now() >= deadline) assert.fail('timed out waiting for the watcher');
    await delay(25);
  }
}

async function runQueuedQuestionScenario(resumed: boolean): Promise<void> {
  const home = await mkdtemp(join(tmpdir(), 'omx-queued-question-'));
  const requests: string[] = [];
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(Buffer.from(chunk));
    const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as { instruction: string };
    requests.push(body.instruction);
    res.end('{}');
  });
  try {
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const address = server.address();
    assert.ok(address && typeof address !== 'string');
    const sessionId = 'omx-queued-question-fixture';
    const threadId = 'native-queued-question-fixture';
    const stateDir = join(home, '.omx', 'state');
    const codexHome = join(home, 'selected-codex-home');
    const date = new Date();
    const stamp = date.toISOString();
    const rolloutDir = join(codexHome, 'sessions', ...stamp.slice(0, 10).split('-'));
    const previousStamp = new Date(date.getTime() - 4 * 86_400_000).toISOString();
    const previousDir = join(codexHome, 'sessions', ...previousStamp.slice(0, 10).split('-'));
    const boundRollout = resumed ? join(previousDir, `rollout-archived-${threadId}.jsonl`) : undefined;
    await mkdir(rolloutDir, { recursive: true });
    if (resumed) await mkdir(previousDir, { recursive: true });
    await mkdir(join(stateDir, 'sessions', sessionId), { recursive: true });
    const bindThread = (nativeId?: string) => writeFile(join(stateDir, 'session.json'), JSON.stringify({
      cwd: home, session_id: sessionId, native_session_id: nativeId,
    }));
    await bindThread(threadId);
    await writeFile(join(codexHome, '.omx-config.json'), JSON.stringify({
      notifications: {
        enabled: true, verbosity: 'agent', custom_webhook_command: {
          enabled: true, events: ['ask-user-question'],
          url: `http://127.0.0.1:${address.port}/test`, instruction: '{{event}} {{question}}',
        },
      },
    }));

    const response = (payload: object, timestamp = stamp) => ({ timestamp, type: 'response_item', payload });
    const call = (id: string, title: string, timestamp = stamp, name = 'request_user_input_async') => response({
      type: 'function_call', name, call_id: id,
      arguments: JSON.stringify({ questions: [{ title, options: ['first', 'second'] }] }),
    }, timestamp);
    const receipt = (id: string, accepted: boolean) => response({
      type: 'function_call_output', call_id: id, output: JSON.stringify({ accepted }),
    });
    const writeRollout = (id: string, records: object[], path = join(rolloutDir, `rollout-${id}.jsonl`)) => writeFile(path,
      [{ type: 'session_meta', payload: { id, cwd: home } }, ...records].map((obj) => JSON.stringify(obj)).join('\n') + '\n');
    await writeRollout(threadId, [
      call('call-pending', 'Not confirmed'),
      call('call-rejected', 'Rejected'), receipt('call-rejected', false),
      call('call-foreign-type', 'Not a question', stamp, 'another_tool'), receipt('call-foreign-type', true),
      call('call-old', 'Old replay', new Date(date.getTime() - 60_000).toISOString()), receipt('call-old', true),
      call('call-accepted', 'Should we use the new setup?'),
      receipt('call-accepted', true), receipt('call-accepted', true),
    ], boundRollout);
    await writeRollout('same-cwd-foreign-thread', [
      call('call-foreign-thread', 'Another session question'), receipt('call-foreign-thread', true),
    ]);
    if (resumed) {
      const decoyDate = new Date(date.getTime() - 3 * 86_400_000).toISOString();
      const decoyDir = join(codexHome, 'sessions', ...decoyDate.slice(0, 10).split('-'));
      await mkdir(decoyDir, { recursive: true });
      await writeRollout('foreign-thread-with-matching-filename', [
        call('call-foreign-history', 'Foreign history question'), receipt('call-foreign-history', true),
      ], join(decoyDir, `rollout-archived-${threadId}.jsonl`));
    }
    const env = Object.fromEntries(Object.entries(process.env).filter(([key]) =>
      !/^(?:OMX_|CODEX_|XDG_|TMUX|(?:http|https|all|no)_proxy$)/i.test(key),
    ));
    Object.assign(env, {
      HOME: home, USERPROFILE: home, CODEX_HOME: codexHome,
      XDG_STATE_HOME: join(home, 'state'), OMX_SESSION_ID: sessionId,
      OMX_OPENCLAW: '1', no_proxy: '*',
    });
    const flush = async () => {
      const child = spawn(process.execPath, [watcher, '--once', '--cwd', home, '--notify-script', hook], {
        cwd: home, env, stdio: ['ignore', 'ignore', 'pipe'],
      });
      let stderr = '';
      child.stderr.setEncoding('utf8').on('data', (chunk: string) => { stderr += chunk; });
      const watchdog = setTimeout(() => child.kill(), 10_000);
      try {
        assert.deepEqual(await once(child, 'close'), [0, null], stderr);
      } finally { clearTimeout(watchdog); }
    };
    await flush();
    await flush();
    assert.deepEqual(requests, ['ask-user-question Should we use the new setup?']);
    const livePath = boundRollout ?? join(rolloutDir, 'rollout-live.jsonl');
    await writeRollout(threadId, [], livePath);
    if (resumed) {
      await utimes(livePath, new Date(previousStamp), new Date(previousStamp));
      await bindThread();
    }
    const live = spawn(process.execPath, [watcher, '--cwd', home, '--notify-script', hook, '--poll-ms', '50'], {
      cwd: home, env, stdio: 'ignore',
    });
    const liveClosed = once(live, 'close');
    const statePath = join(stateDir, 'notify-fallback-state.json');
    const readState = async () => JSON.parse(await readFile(statePath, 'utf8').catch(() => '{}'));
    const append = (record: object) => appendFile(livePath, JSON.stringify(record) + '\n');
    const now = () => new Date().toISOString();
    try {
      await waitFor(async () => {
        const state = await readState();
        return state.pid === live.pid && state.tracked_files >= (resumed ? 1 : 3);
      });
      if (resumed) {
        await bindThread(threadId);
        await waitFor(async () => (await readState()).tracked_files === 2);
      }
      const count = (await readState()).tracked_file_checks;
      await append(call('call-streamed', 'Same thread across reads?', now()));
      await waitFor(async () => (await readState()).tracked_file_checks > count);
      await append(response({ type: 'function_call_output', call_id: 'call-streamed', output: '{"accepted":true}' }, now()));
      await waitFor(async () => requests.length === 2);
      const trackedChecks = (await readState()).tracked_file_checks;
      const replacement = join(rolloutDir, 'replacement.tmp');
      await writeRollout('replacement-foreign-thread', [
        response({ type: 'message', content: 'padding'.repeat(100) }, now()),
        call('call-replaced', 'Foreign title must not leak', now()),
        response({ type: 'function_call_output', call_id: 'call-replaced', output: '{"accepted":true}' }, now()),
      ], replacement);
      await rename(replacement, livePath);
      await waitFor(async () => (await readState()).tracked_file_checks > trackedChecks);
      assert.deepEqual(requests, [
        'ask-user-question Should we use the new setup?',
        'ask-user-question Same thread across reads?',
      ]);
    } finally {
      live.kill();
      await liveClosed;
    }
  } finally {
    server.close();
    await rm(home, { recursive: true, force: true });
  }
}

it('notifies once for a confirmed queued question in the owning Codex thread only',
  () => runQueuedQuestionScenario(false));
it('notifies when a resumed thread still writes to an older dated rollout',
  () => runQueuedQuestionScenario(true));
