import { test, type TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { State } from '../src/state.js';
import { TurnReaction } from '../src/turn-reaction.js';

function fixture(t: TestContext) {
  const dir = mkdtempSync(join(tmpdir(), 'turn-reaction-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const file = join(dir, 'state.json');
  return { file, state: new State(file) };
}
const allowed = async () => true;

test('markers are history: turns and restarts only add reactions, never remove them', async t => {
  const { file, state } = fixture(t), calls: string[] = [];
  const transport = {
    send: async (room: string, id: string, key: string) => { calls.push(`send ${room} ${id} ${key}`); return '$reaction'; },
  };
  const first = new TurnReaction(state, '@bot:test', transport);
  await first.started();
  await first.completed('!first:test', '$reply', allowed);
  await first.started();
  await first.completed('!second:test', '$next', allowed);
  const restarted = new TurnReaction(new State(file), '@bot:test', transport);
  await restarted.started();
  await restarted.completed('!third:test', '$later', allowed);
  assert.deepEqual(calls, [
    'send !first:test $reply ⬜',
    'send !second:test $next ⬜',
    'send !third:test $later ⬜',
  ]);
});

test('thinking marks every human message handed to the model and keeps them all', async t => {
  const { state } = fixture(t); const calls: string[] = [];
  const reaction = new TurnReaction(state, '@bot:test', {
    send: async (room, id, key) => { calls.push(`send ${room} ${id} ${key}`); return `$r${calls.length}`; },
  });
  await reaction.started();
  await reaction.thinking('!room:test', '$question', allowed);
  await reaction.thinking('!room:test', '$correction', allowed);
  await reaction.completed('!room:test', '$reply', allowed);
  await reaction.started();
  assert.deepEqual(calls, [
    'send !room:test $question 👀',
    'send !room:test $correction 👀',
    'send !room:test $reply ⬜',
  ]);
});

test('legacy removal receipts are dropped on load and cause no cleanup', async t => {
  const { file } = fixture(t);
  writeFileSync(file, JSON.stringify({ version: 1, sessions: {}, seen: [], turnReactions: {
    '@bot:test': [{ room: '!old:test', eventId: '$old' }],
  } }));
  const state = new State(file);
  await new TurnReaction(state, '@bot:test', {
    send: async () => { assert.fail('Loading legacy receipts must not send anything'); },
  }).started();
  state.saveHomeReply('@bot:test', { room: '!home:test', eventId: '$home' });
  assert.equal('turnReactions' in JSON.parse(readFileSync(file, 'utf8')), false);
});

test('thinking sends nothing when reactions are not allowed', async t => {
  const { state } = fixture(t);
  const reaction = new TurnReaction(state, '@bot:test', {
    send: async () => { assert.fail('Must not mark an inaccessible room'); },
  });
  await reaction.thinking('!room:test', '$question', async () => false);
});

test('a turn starting while the 👀 send is in flight keeps the delivered marker', async t => {
  const { state } = fixture(t); const sent: string[] = [];
  let finish!: (id: string) => void, sending!: () => void;
  const ready = new Promise<void>(resolve => { sending = resolve; });
  const reaction = new TurnReaction(state, '@bot:test', {
    send: (_room, id) => { sending(); return new Promise(resolve => { finish = () => { sent.push(id); resolve('$reaction'); }; }); },
  });
  const thinking = reaction.thinking('!room:test', '$question', allowed);
  await ready;
  const start = reaction.started();
  finish('$reaction');
  await Promise.all([thinking, start]);
  assert.deepEqual(sent, ['$question']);
});

test('a new task invalidates completion waiting for access checks', async t => {
  const { state } = fixture(t);
  let finish!: (ok: boolean) => void, checking!: () => void;
  const ready = new Promise<void>(resolve => { checking = resolve; });
  const reaction = new TurnReaction(state, '@bot:test', {
    send: async () => { assert.fail('Must not mark a running task'); },
  });
  const complete = reaction.completed('!room:test', '$reply', () => {
    checking(); return new Promise(resolve => { finish = resolve; });
  });
  await ready;
  const start = reaction.started(); finish(true);
  await Promise.all([complete, start]);
});

test('disabled or busy completion sends no marker', async t => {
  const { state } = fixture(t);
  const reaction = new TurnReaction(state, '@bot:test', {
    send: async () => { assert.fail('Disabled'); },
  });
  await reaction.completed('!room:test', '$reply', async () => false);
});

test('shared completion mirrors the latest home reply across restart, and both markers stay', async t => {
  const { file, state } = fixture(t), calls: string[] = [];
  const transport = {
    send: async (room: string, id: string, key: string) => { calls.push(`send ${room} ${id} ${key}`); return `${room}-reaction`; },
  };
  const first = new TurnReaction(state, '@bot:test', transport, '!home:test');
  first.rememberReply('!home:test', '$older');
  first.rememberReply('!home:test', '$attachment');
  first.rememberReply('!shared:test', '$unrelated');
  const reaction = new TurnReaction(new State(file), '@bot:test', transport, '!home:test');
  await reaction.completed('!shared:test', '$reply', allowed);
  await new TurnReaction(new State(file), '@bot:test', transport, '!home:test').started();
  assert.deepEqual(calls, ['send !shared:test $reply ⬜', 'send !home:test $attachment ⬜']);
});

test('home replies are marked once; absent, changed or inaccessible homes are not mirrored', async t => {
  const { state } = fixture(t), sent: string[] = [];
  const transport = { send: async (room: string) => { sent.push(room); return '$reaction'; } };
  const reaction = new TurnReaction(state, '@bot:test', transport, '!home:test');
  await reaction.completed('!shared:test', '$first', allowed);
  assert.deepEqual(sent.splice(0), ['!shared:test']);
  await reaction.completed('!home:test', '$home', allowed);
  assert.deepEqual(sent.splice(0), ['!home:test']);
  await reaction.completed('!shared:test', '$second', async room => room !== '!home:test');
  assert.deepEqual(sent.splice(0), ['!shared:test']);
  await new TurnReaction(state, '@bot:test', transport, '!different:test').completed('!shared:test', '$third', allowed);
  assert.deepEqual(sent, ['!shared:test']);
});

test('a start while the home mirror is in flight keeps both delivered markers', async t => {
  const { state } = fixture(t); const sent: string[] = [];
  let finish!: (id: string) => void, sending!: () => void;
  const ready = new Promise<void>(resolve => { sending = resolve; });
  const reaction = new TurnReaction(state, '@bot:test', {
    send: async room => {
      if (room !== '!home:test') { sent.push(room); return '$shared'; }
      sending(); return new Promise(resolve => { finish = () => { sent.push(room); resolve('$home-reaction'); }; });
    },
  }, '!home:test');
  reaction.rememberReply('!home:test', '$home');
  const complete = reaction.completed('!shared:test', '$reply', allowed);
  await ready;
  const start = reaction.started(); finish('$home-reaction');
  await Promise.all([complete, start]);
  assert.deepEqual(sent, ['!shared:test', '!home:test']);
});

test('a start while the home access check is pending skips the mirror, keeping the first marker', async t => {
  const { state } = fixture(t); const sent: string[] = [];
  let finish!: (ok: boolean) => void, checking!: () => void;
  const ready = new Promise<void>(resolve => { checking = resolve; });
  const reaction = new TurnReaction(state, '@bot:test', {
    send: async room => { sent.push(room); return '$reaction'; },
  }, '!home:test');
  reaction.rememberReply('!home:test', '$home');
  const complete = reaction.completed('!shared:test', '$reply', async room => {
    if (room !== '!home:test') return true;
    checking(); return new Promise(resolve => { finish = resolve; });
  });
  await ready;
  const start = reaction.started(); finish(true);
  await Promise.all([complete, start]);
  assert.deepEqual(sent, ['!shared:test']);
});

test('queued work before the second send marks only the reply room', async t => {
  const { state } = fixture(t); let idle = true; const sent: string[] = [];
  const reaction = new TurnReaction(state, '@bot:test', {
    send: async room => { sent.push(room); return '$reaction'; },
  }, '!home:test');
  reaction.rememberReply('!home:test', '$home');
  await reaction.completed('!shared:test', '$reply', async room => {
    if (room === '!home:test') idle = false;
    return idle;
  });
  assert.deepEqual(sent, ['!shared:test']);
});

test('a failed send propagates without cleanup, and the next turn still marks its reply', async t => {
  const { state } = fixture(t); const sent: string[] = []; let fail = true;
  const reaction = new TurnReaction(state, '@bot:test', {
    send: async (room, id) => { if (fail) throw new Error('offline'); sent.push(`${room} ${id}`); return '$reaction'; },
  });
  await assert.rejects(reaction.completed('!room:test', '$reply', allowed), /offline/);
  fail = false;
  await reaction.started();
  await reaction.completed('!room:test', '$next', allowed);
  assert.deepEqual(sent, ['!room:test $next']);
});

test('a duplicate annotation is success: repeated signals do not fail or storm', async t => {
  const { state } = fixture(t); const sent: string[] = [];
  const reaction = new TurnReaction(state, '@bot:test', {
    send: async (room, id, key) => { sent.push(`${room} ${id} ${key}`); throw Object.assign(new Error('duplicate'), { errcode: 'M_DUPLICATE_ANNOTATION' }); },
  });
  await reaction.thinking('!room:test', '$question', allowed);
  await reaction.thinking('!room:test', '$question', allowed);
  await reaction.completed('!room:test', '$reply', allowed);
  assert.deepEqual(sent, ['!room:test $question 👀', '!room:test $question 👀', '!room:test $reply ⬜']);
});
