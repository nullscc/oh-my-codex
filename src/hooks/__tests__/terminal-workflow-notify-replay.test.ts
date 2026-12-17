import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, it } from 'node:test';
import { recordNotifySkillActivation } from '../../scripts/notify-hook.js';
import { classifyKeywordInput, recordSkillActivation } from '../keyword-detector.js';

const sessionId = 'test-notify-replay-session';
const threadId = 'test-notify-replay-thread';
const turnId = 'test-notify-replay-complete-turn';

async function fixture(run: (cwd: string, stateDir: string, scoped: string) => Promise<void>) {
  const cwd = await mkdtemp(join(tmpdir(), 'omx-workflow-replay-'));
  try {
    const stateDir = join(cwd, '.omx', 'state');
    const scoped = join(stateDir, 'sessions', sessionId);
    await mkdir(scoped, { recursive: true });
    await run(cwd, stateDir, scoped);
  } finally {
    await rm(cwd, { recursive: true, force: true });
  }
}

function completion(mode: string, overrides: Record<string, unknown> = {}) {
  return JSON.stringify({
    mode, active: false, current_phase: 'complete', session_id: sessionId, thread_id: threadId,
    turn_id: turnId, completed_at: '2026-12-17T00:00:00Z', ...overrides,
  }, null, 2);
}

function notify(cwd: string, stateDir: string, text: string, identity = { sessionId, threadId, turnId }) {
  return recordNotifySkillActivation({
    stateDir, sourceCwd: cwd, text, ...identity,
    payload: {
      type: 'agent-turn-complete', 'thread-id': identity.threadId, 'turn-id': identity.turnId,
      'last-assistant-message': '本轮结果已经交付。',
    },
  });
}

describe('terminal workflow replay at notify completion', () => {
  for (const [mode, text] of [
    ['ralplan', '$ralplan prepare acceptance checks'],
    ['ralplan', 'consensus plan for this rollout'],
    ['deep-interview', '$deep-interview the feature'],
    ['deep-interview', 'interview me about this feature'],
    ['ultragoal', '$ultragoal deliver the project'],
    ['ultraqa', '$ultraqa test the feature'],
    ['autoresearch', '$autoresearch verify evaluator'],
    ['autopilot', '$autopilot deliver the project'],
    ['team', '$team coordinate the jobs'],
    ['team', 'coordinated team to split the jobs'],
  ] as const) {
    it(`preserves an exact terminal receipt for "${text}" without assuming assistant wording`, async () => {
      await fixture(async (cwd, stateDir, scoped) => {
        assert.equal(classifyKeywordInput(text).matches[0]?.skill, mode);
        const path = join(scoped, `${mode}-state.json`);
        const before = completion(mode);
        await writeFile(path, before);
        const activation = await notify(cwd, stateDir, text);
        assert.equal(await readFile(path, 'utf8'), before);
        assert.equal(activation, null);
        assert.equal(existsSync(join(scoped, 'skill-active-state.json')), false);
      });
    });
  }

  it('does not promote a deferred skill when the leading planner already finished', async () => {
    await fixture(async (cwd, stateDir, scoped) => {
      const path = join(scoped, 'ralplan-state.json');
      const before = completion('ralplan');
      await writeFile(path, before);
      assert.equal(await notify(cwd, stateDir, '$ralplan $ultraqa verify this plan'), null);
      assert.equal(await readFile(path, 'utf8'), before);
      assert.equal(existsSync(join(scoped, 'ultraqa-state.json')), false);
    });
  });

  for (const mode of ['ralplan', 'deep-interview']) {
    it(`does not promote execution listed before a closed ${mode} planner`, async () => {
      await fixture(async (cwd, stateDir, scoped) => {
        const path = join(scoped, `${mode}-state.json`);
        const before = completion(mode);
        await writeFile(path, before);
        assert.equal(await notify(cwd, stateDir, `$ultragoal $${mode} verify this plan`), null);
        assert.equal(await readFile(path, 'utf8'), before);
        assert.equal(existsSync(join(scoped, 'ultragoal-state.json')), false);
      });
    });
  }

  it('lets the original planner run when the first-listed, deferred execution is closed', async () => {
    await fixture(async (cwd, stateDir, scoped) => {
      const path = join(scoped, 'ultragoal-state.json');
      const before = completion('ultragoal');
      await writeFile(path, before);
      const activation = await notify(cwd, stateDir, '$ultragoal $ralplan verify this plan');
      assert.equal(activation?.skill, 'ralplan');
      assert.deepEqual(activation?.active_skills?.map(entry => entry.skill), ['ralplan']);
      assert.equal(await readFile(path, 'utf8'), before);
    });
  });

  it('does not advance the Autopilot parent to a sealed deferred child', async () => {
    await fixture(async (cwd, stateDir, scoped) => {
      await writeFile(join(scoped, 'skill-active-state.json'), JSON.stringify({
        version: 1, active: true, skill: 'autopilot', keyword: '$autopilot', phase: 'ralplan',
        session_id: sessionId, thread_id: threadId, turn_id: turnId,
        active_skills: [{ skill: 'autopilot', active: true, phase: 'ralplan', session_id: sessionId }],
      }));
      await writeFile(join(scoped, 'autopilot-state.json'), JSON.stringify({
        mode: 'autopilot', active: true, current_phase: 'ralplan',
        session_id: sessionId, thread_id: threadId, turn_id: turnId,
      }));
      const plannerPath = join(scoped, 'ralplan-state.json');
      const plannerBefore = completion('ralplan', { active: true, current_phase: 'planning', completed_at: undefined });
      await writeFile(plannerPath, plannerBefore);
      const closedPath = join(scoped, 'ultragoal-state.json');
      const closedBefore = completion('ultragoal');
      await writeFile(closedPath, closedBefore);
      const activation = await notify(cwd, stateDir, '$ultragoal $ralplan verify this plan');
      assert.equal(activation?.transition_error, undefined);
      assert.equal(activation?.skill, 'autopilot');
      assert.equal(activation?.supervised_child_skill, 'ralplan');
      assert.equal(activation?.supervised_child_keyword, '$ralplan');
      assert.equal(JSON.parse(await readFile(join(scoped, 'autopilot-state.json'), 'utf8')).current_phase, 'ralplan');
      assert.equal(await readFile(plannerPath, 'utf8'), plannerBefore);
      assert.equal(await readFile(closedPath, 'utf8'), closedBefore);
    });
  });

  it('releases a stale interview lock on cancellation without replacing the terminal detail', async () => {
    await fixture(async (cwd, stateDir, scoped) => {
      await recordSkillActivation({
        stateDir, sourceCwd: cwd, text: '$deep-interview clarify the task', sessionId, threadId, turnId,
      });
      const path = join(scoped, 'deep-interview-state.json');
      const before = completion('deep-interview');
      await writeFile(path, before);
      const activation = await notify(cwd, stateDir, 'abort now');
      assert.equal(activation?.skill, 'deep-interview');
      assert.equal(activation?.active, false);
      assert.equal(activation?.input_lock?.active, false);
      assert.equal(await readFile(path, 'utf8'), before);
    });
  });

  it('excludes an exactly closed secondary from explicit requests and stale active projections', async () => {
    await fixture(async (cwd, stateDir, scoped) => {
      const path = join(scoped, 'ultraqa-state.json');
      const before = completion('ultraqa');
      await writeFile(path, before);
      await writeFile(join(scoped, 'skill-active-state.json'), JSON.stringify({
        version: 1, active: true, skill: 'ultraqa', keyword: '$ultraqa', phase: 'reviewing',
        session_id: sessionId, thread_id: threadId, turn_id: turnId,
        active_skills: [{ skill: 'ultraqa', active: true, phase: 'reviewing', session_id: sessionId }],
      }));
      const activation = await notify(cwd, stateDir, '$ultragoal $ultraqa verify this build');
      assert.equal(activation?.skill, 'ultragoal');
      assert.deepEqual(activation?.active_skills?.map(entry => entry.skill), ['ultragoal']);
      assert.equal(await readFile(path, 'utf8'), before);
    });
  });

  for (const [label, state, identity] of [
    ['a different turn', {}, { sessionId, threadId, turnId: 'new-turn' }],
    ['a different thread', {}, { sessionId, threadId: 'new-thread', turnId }],
    ['a foreign stored session', { session_id: 'foreign-session' }, { sessionId, threadId, turnId }],
    ['malformed stored session', { session_id: 17 }, { sessionId, threadId, turnId }],
    ['no selected session', {}, { sessionId: '', threadId, turnId }],
    ['missing turn identity', { turn_id: undefined }, { sessionId, threadId, turnId }],
    ['missing thread identity', { thread_id: undefined }, { sessionId, threadId, turnId }],
    ['an inactive nonterminal record', { current_phase: 'planning', completed_at: undefined }, { sessionId, threadId, turnId }],
    ['contradictory terminal evidence', { run_outcome: 'continue' }, { sessionId, threadId, turnId }],
    ['a foreign mode owner', { owner_codex_session_id: 'foreign-owner' }, { sessionId, threadId, turnId }],
  ] as const) {
    it(`does not suppress ${label} as an exact terminal replay`, async () => {
      await fixture(async (cwd, stateDir, scoped) => {
        await writeFile(join(scoped, 'ralplan-state.json'), completion('ralplan', state));
        const result = await notify(cwd, stateDir, '$ralplan prepare acceptance checks', identity);
        assert.equal(result?.skill, 'ralplan');
        assert.equal(result?.active, true);
      });
    });
  }

  for (const [label, fields] of [
    ['run outcome', { current_phase: undefined, completed_at: undefined, run_outcome: 'failed' }],
    ['lifecycle outcome', { current_phase: undefined, completed_at: undefined, lifecycle_outcome: 'userinterlude' }],
    ['completion timestamp', { current_phase: undefined }],
    ['exact scoped path with legacy missing session_id', { session_id: undefined }],
  ] as const) {
    it(`recognizes explicit closeout by ${label}`, async () => {
      await fixture(async (cwd, stateDir, scoped) => {
        const path = join(scoped, 'ralplan-state.json');
        const before = completion('ralplan', fields);
        await writeFile(path, before);
        assert.equal(await notify(cwd, stateDir, 'consensus plan for this rollout'), null);
        assert.equal(await readFile(path, 'utf8'), before);
      });
    });
  }

  it('does not use an unscoped root terminal record to suppress fresh activation', async () => {
    await fixture(async (cwd, stateDir, scoped) => {
      const root = join(stateDir, 'ralplan-state.json');
      const before = completion('ralplan');
      await writeFile(root, before);
      const result = await notify(cwd, stateDir, '$ralplan prepare acceptance checks');
      assert.equal(result?.skill, 'ralplan');
      assert.equal(existsSync(join(scoped, 'ralplan-state.json')), true);
      assert.equal(await readFile(root, 'utf8'), before);
    });
  });
});
