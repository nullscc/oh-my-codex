import { spawnSync } from 'node:child_process';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { it } from 'node:test';
import { shellEscapeArg } from '../../openclaw/dispatcher.js';

it('correlates command handoff only while debugging is enabled and does not log the command or message', () => {
  const wd = mkdtempSync(join(tmpdir(), 'omx-decision-trace-'));
  try {
    const dir = join(wd, 'omx');
    mkdirSync(dir);
    const sender = join(wd, 'sender.mjs');
    const output = join(wd, 'send.jsonl');
    writeFileSync(sender, `import { appendFileSync } from 'node:fs';
      appendFileSync(${JSON.stringify(output)}, JSON.stringify({
        trace: process.env.OMX_NTFY_TRACE_ID || null,
        instruction: process.argv[2],
      }) + '\\n');`);
    writeFileSync(join(wd, '.omx-config.json'), JSON.stringify({ notifications: {
      enabled: true,
      verbosity: 'agent',
      custom_cli_command: {
        enabled: true,
        command: `:; ${shellEscapeArg(process.execPath)} ${shellEscapeArg(sender)} {{instruction}}`,
        instruction: '{{question}}',
        events: ['ask-user-question'],
      },
    } }));
    const indexUrl = new URL('../index.js', import.meta.url).href;
    const traceUrl = new URL('../decision-trace.js', import.meta.url).href;
    const result = spawnSync(process.execPath, ['--input-type=module', '-e', `
      import { existsSync, unlinkSync, writeFileSync } from 'node:fs';
      import { notifyLifecycle } from ${JSON.stringify(indexUrl)};
      import { startNotificationDecisionTrace } from ${JSON.stringify(traceUrl)};
      const marker = 'omx/notify-debug.enabled';
      const log = 'omx/notify-debug.jsonl';
      const send = (id, trace) => notifyLifecycle('ask-user-question', {
        sessionId: id, question: "private notification 'content'\\nsecond line",
      }, undefined, { notificationTrace: trace });
      await send('off-before');
      if (existsSync(log)) throw Error('logging active without marker');
      writeFileSync(marker, '');
      const trace = startNotificationDecisionTrace('ask-user-question', {
        sessionId: 'on', questionId: 'question-01', turnId: 'not a valid ID',
      });
      await send('on', trace);
      process.env.OMX_OPENCLAW_COMMAND = '0';
      await send('disabled-command');
      process.env.OMX_OPENCLAW_COMMAND = '1';
      unlinkSync(marker);
      await send('off-after');
      if (process.env.OMX_NTFY_TRACE_ID !== 'OMX-0000000000') throw Error('parent env mutated');
    `], {
      cwd: wd, encoding: 'utf8', timeout: 10_000, env: {
        PATH: process.env.PATH, SystemRoot: process.env.SystemRoot, HOME: wd, CODEX_HOME: wd,
        XDG_STATE_HOME: wd, OMX_OPENCLAW: '1', OMX_OPENCLAW_COMMAND: '1', OMX_NTFY_TRACE_ID: 'OMX-0000000000',
      },
    });
    assert.equal(result.status, 0, result.stderr || result.stdout);
    const log = join(dir, 'notify-debug.jsonl');
    const raw = readFileSync(log, 'utf8');
    const rows = raw.trim().split('\n').map(line => JSON.parse(line));
    assert.deepEqual(rows.map(row => row.stage), [
      'candidate', 'dispatch', 'handoff', 'result', 'candidate', 'dispatch', 'skipped',
    ]);
    assert.deepEqual(rows.slice(0, 4).map(row => row.question_id), Array(4).fill('question-01'));
    assert.deepEqual(rows.slice(0, 4).map(row => row.session_id), Array(4).fill('on'));
    assert.equal(new Set(rows.slice(0, 4).map(row => row.trace_id)).size, 1);
    assert.match(rows[0].trace_id, /^OMX-[A-F0-9]{10}$/);
    assert.equal(rows[2].reason, 'command_gateway');
    assert.equal(rows[6].reason, 'command_disabled');
    assert.doesNotMatch(raw, /private notification|not a valid ID|sender\.mjs/);
    if (process.platform !== 'win32') assert.equal(statSync(log).mode & 0o777, 0o600);
    const sends = readFileSync(output, 'utf8').trim().split('\n').map(line => JSON.parse(line));
    assert.deepEqual(sends.map(send => send.trace), [null, rows[0].trace_id, null]);
    assert.ok(sends.every(send => send.instruction === "private notification 'content'\nsecond line"));
  } finally {
    rmSync(wd, { recursive: true, force: true });
  }
});
