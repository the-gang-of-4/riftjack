import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, rmSync, realpathSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { WorkerBridge, workerTaskAllowed, workerInitiative } from '../src/worker-bridge.js';
import { WorkerQueue } from '../src/worker-queue.js';
import { prepareWorkerReply } from '../src/worker-replies.js';
import { WorkerService } from '../src/worker-service.js';
import { ConversationLinks } from '../src/conversation-links.js';
import { SharedBacklog } from '../src/shared-backlog.js';
import { State } from '../src/state.js';
import { AGENT_TRIGGER, GRANT, sessionKey, type MatrixEvent } from '../src/bridge.js';
import { DeliveryReceipts } from '../src/delivery-receipts.js';
import { linkedRoomMessages, roomMessageDelivery } from '../src/room-messages.js';

const owner = '@alice:test', bot = '@worker:test', peer = '@builder:test', home = '!home:test', room = '!team:test';
const event = (id: string, body = 'hello', sender = owner): MatrixEvent => ({ type: 'm.room.message', event_id: id,
  sender, origin_server_ts: Date.now(), content: { msgtype: 'm.text', body } });
const key = sessionKey(home, event('$anchor'));
function fixture(t: { after(fn: () => void): void }) {
  const dir = realpathSync(mkdtempSync(join(tmpdir(), 'worker-shared-')));
  const state = new State(join(dir, 'state.json')); state.update(key, { grok: 'original-conversation' });
  const config = { version: 1, agents: [{ bot, owner, home, session: 'original-conversation' }], rooms: [{ room, owner, bots: [bot, peer] }] };
  const path = join(dir, 'links.json'), history = join(dir, 'history.json');
  writeFileSync(path, JSON.stringify(config));
  const load = () => new ConversationLinks(path, history, [{ userId: bot, kind: 'grok', name: 'Worker', accessToken: 'test' }], state, owner);
  let links = load(), queue = new WorkerQueue(join(dir, 'queue.sqlite'));
  let allowed = true, stopping = false, sent = 0;
  const control: string[] = [];
  let receipts = new DeliveryReceipts(join(dir, 'receipts.json'));
  const authorize = async () => allowed;
  const service = () => new WorkerService(queue, join(dir, 'uploads'), 1000, {
    initiative: { intervalMs: 60_000, prepare: (source, text, id) => workerInitiative(source, text, id, bot, links) },
    allowed: task => workerTaskAllowed(task, { bot, links, state, stopping: () => stopping, allowed: authorize }),
    receive: async () => undefined,
    prompt: task => links.prompt(bot, task.room, task.event, task.event.content?.body ?? ''),
    prompted: () => links.acknowledge(bot),
    prepare: async task => task.response!.text === 'NO_REPLY' ? [] : [task.response],
    send: async () => { sent++; return '$answer'; }, report: error => { throw error; },
    roomAllowed: async () => allowed,
    rooms: (task, input, signal, guard, outbox) => {
      const context = { room: task.room, event: task.event, key: task.context!.key };
      return roomMessageDelivery(linkedRoomMessages(links, bot, context, {
        allowed: async () => { await guard(); return allowed; }, stopping: () => stopping,
        send: async () => { await guard(); sent++; return '$sent'; },
        read: async (_room, id) => ({ ...event(id, 'image', peer), content: { msgtype: 'm.file', body: 'image', file: { url: 'mxc://test/image' } as any } }),
        receive: async (_event, _key, _signal, check) => {
          await check(); const path = join(dir, 'input.txt'); writeFileSync(path, 'input');
          return { path, name: 'input.txt', mimetype: 'text/plain', size: 5, image: false };
        },
        maxBytes: 1000,
        sendFiles: async (_room, files, _signal, check) => { await check(); assert.equal(files.length, 1); sent++; },
      }), () => receipts.scoped({ room: task.room, sender: owner, key, session: task.context!.session }, 'rooms'), 1000)(input, signal, outbox);
    },
  });
  let worker = service();
  const bridge = () => new WorkerBridge({ botId: bot, links, authorized: sender => sender === owner, privateRoom: authorize,
    queue, service: worker, state, since: 1, reply: async (_room, _event, text) => { control.push(text); } });
  let inbox = bridge();
  t.after(() => { worker.stop(); queue.close(); rmSync(dir, { recursive: true, force: true }); });
  return { dir, state, config, path, load, control,
    get links() { return links; }, get queue() { return queue; }, get worker() { return worker; }, get inbox() { return inbox; }, get sent() { return sent; },
    deny() { allowed = false; }, stop() { stopping = true; },
    restart() { worker.stop(); queue.close(); queue = new WorkerQueue(join(dir, 'queue.sqlite')); links = load();
      receipts = new DeliveryReceipts(join(dir, 'receipts.json')); worker = service(); inbox = bridge(); },
  };
}

test('a worker receives full background batches without a new human message or mention', async t => {
  const f = fixture(t);
  await f.inbox.handle(room, event('$observation', 'x'.repeat(30000), peer));
  const pump = () => new SharedBacklog(f.links, bot, { idle: () => !f.inbox.busy && !f.inbox.pendingTurns,
    deliver: (...args) => f.inbox.resumeBacklog(...args) });
  await pump().pump(); await pump().pump();
  assert.equal(f.queue.list().length, 1);
  f.restart(); // The queued notice survives restart, including its binding.
  await pump().pump(); assert.equal(f.queue.list().length, 1);
  const first = (await f.worker.claim())!;
  const a = JSON.parse(first.text.split('\n')[1]);
  assert.equal(a.trigger, 'shared-backlog'); assert.equal(a.author, 'connector');
  assert.equal(a.unreadSharedMessages[0].offset, 0); assert.equal(a.unreadSharedMessages[0].continues, true);
  await pump().pump(); assert.equal(f.queue.list().length, 1); // A leased worker is not idle.
  await f.worker.release(first.id, first.lease!);
  const retry = (await f.worker.claim())!;
  assert.equal(retry.text, first.text); // Cached prompt; no cursor skip on re-claim.
  await f.worker.complete(retry.id, retry.lease!, { text: 'NO_REPLY' });
  while (f.worker.busy) await new Promise(r => setTimeout(r, 1));
  await pump().pump();
  const second = (await f.worker.claim())!;
  const b = JSON.parse(second.text.split('\n')[1]);
  assert.equal(b.unreadSharedMessages[0].offset, 11600);
  assert.equal(f.links.peerCredit(bot), 0); assert.equal(f.sent, 0);
});

test('queued ordinary worker tasks take priority and cancelled backlog notices do not repeat', async t => {
  const f = fixture(t);
  await f.inbox.handle(home, event('$human', 'Continue'));
  await f.inbox.handle(room, event('$observation', 'x'.repeat(30000), peer));
  const pump = () => new SharedBacklog(f.links, bot, { idle: () => !f.inbox.busy && !f.inbox.pendingTurns,
    deliver: (...args) => f.inbox.resumeBacklog(...args) });
  await pump().pump(); assert.equal(f.queue.list().length, 1);
  const ordinary = (await f.worker.claim())!;
  assert.equal(JSON.parse(ordinary.text.split('\n')[1]).trigger, 'human-message');
  await f.worker.complete(ordinary.id, ordinary.lease!, { text: 'NO_REPLY' });
  while (f.worker.busy) await new Promise(r => setTimeout(r, 1));
  await pump().pump();
  const next = f.queue.list('queued')[0]; assert.ok(next);
  f.queue.cancel(next.id);
  f.restart(); await pump().pump();
  assert.equal(f.queue.list('queued').length, 0);
  const normal = f.links.prompt(bot, room, event('$new'), 'Continue');
  assert.equal(JSON.parse(normal.split('\n')[1]).unreadSharedMessages[0].offset, 11600);
});

test('worker backlog admission rechecks access, session and pending work after awaiting privacy', async t => {
  const f = fixture(t);
  await f.inbox.handle(room, event('$observation', 'x'.repeat(12000), peer));
  const next = f.links.backlog(bot)!;
  const accept = () => f.links.backlogAdmitted(bot, room, next.event.event_id!);
  f.deny();
  assert.equal(await f.inbox.resumeBacklog(room, next.event, next.session, accept, () => true), false);
  assert.equal(f.queue.list().length, 0); assert.ok(f.links.backlog(bot));
  const racing = new WorkerBridge({ botId: bot, links: f.links, state: f.state, queue: f.queue, service: f.worker,
    authorized: () => true, privateRoom: async () => {
      f.queue.enqueue(home, event('$earlier'), key + '\noriginal-conversation'); return true;
    }, reply: async () => {} });
  assert.equal(await racing.resumeBacklog(room, next.event, next.session, accept, () => true), false);
  assert.equal(f.queue.list().length, 1); assert.ok(f.links.backlog(bot));
});

test('worker initiative returns to the pinned home and can send to linked rooms without new peer credit', async t => {
  const f = fixture(t);
  await f.inbox.handle(room, event('$human', 'question'));
  const source = (await f.worker.claim())!;
  await f.worker.complete(source.id, source.lease!, { text: 'NO_REPLY' });
  while (f.worker.busy) await new Promise(r => setTimeout(r, 1));
  const credit = f.links.peerCredit(bot);
  const receipt = await f.worker.initiate(source.id, { id: 'report', text: 'Share the result.' });
  const task = (await f.worker.claim())!;
  assert.equal(task.id, receipt.id); assert.equal(task.room, home);
  assert.equal(task.conversation, source.conversation);
  const context = JSON.parse(task.text.split('\n')[1]);
  assert.equal(context.author, 'connector'); assert.equal(context.trigger, 'background');
  assert.equal(f.links.peerCredit(bot), credit);
  await f.worker.rooms(task.id, task.lease!, { action: 'send', room, id: 'result', text: 'The work is complete.' });
  assert.equal(f.sent, 1);
  f.deny();
  await assert.rejects(f.worker.rooms(task.id, task.lease!, { action: 'send', room, id: 'late', text: 'late' }), /privacy changed/);
});

test('Grok uses its pinned existing conversation across rooms, with durable contextual claims', async t => {
  const f = fixture(t);
  await f.inbox.handle(home, event('$private', 'private question'));
  const privateTask = (await f.worker.claim())!;
  assert.equal(privateTask.room, home); assert.equal(privateTask.type, 'private'); assert.deepEqual(privateTask.agents, []);
  f.queue.cancel(privateTask.id);
  await f.inbox.handle(room, event('$observation', 'peer observation', peer));
  await f.inbox.handle(room, event('$shared', 'team question'));
  const task = (await f.worker.claim())!;
  assert.equal(task.conversation, privateTask.conversation); assert.equal(task.type, 'shared'); assert.deepEqual(task.agents, [bot, peer]);
  const context = JSON.parse(task.text.split('\n')[1]);
  assert.equal(context.visibility, 'shared'); assert.equal(context.room, room);
  assert.match(task.text, /peer observation/); assert.doesNotMatch(task.text, /private question/);
  await f.worker.release(task.id, task.lease!); f.restart();
  const retry = (await f.worker.claim())!;
  assert.equal(retry.id, task.id); assert.equal(retry.text, task.text); assert.equal(retry.attempt, 2);
  await assert.rejects(f.worker.rooms(retry.id, task.lease!, { action: 'list' }), /replaced/);
  await f.worker.complete(retry.id, retry.lease!, { text: 'NO_REPLY' });
  while (f.worker.busy) await new Promise(r => setTimeout(r, 1));
  assert.equal(f.queue.get(task.id).status, 'delivered'); assert.equal(f.sent, 0);
});

test('shared addressing, stale events and outsiders cannot queue worker turns; reset stays pinned', async t => {
  const f = fixture(t);
  const addressed = event('$other'); addressed.content!['m.mentions'] = { user_ids: [peer] };
  await f.inbox.handle(room, addressed);
  await f.inbox.handle(room, event('$intruder', 'hello', '@outsider:test'));
  await f.inbox.handle(room, { ...event('$old'), origin_server_ts: 0 });
  assert.equal(f.queue.list().length, 0);
  await f.inbox.handle(room, event('$one'));
  await f.inbox.handle(room, event('$one'));
  assert.equal(f.queue.list().length, 1);
  await f.inbox.handle(home, event('$reset', '!reset'));
  assert.equal(f.state.session(key).grok, 'original-conversation'); assert.match(f.control.at(-1)!, /pinned session/);
  f.deny(); await f.inbox.handle(room, event('$denied'));
  assert.equal(f.queue.list().length, 2);
  assert.equal(await f.worker.claim(), null); assert.equal(f.queue.list()[0].status, 'cancelled');
});

test('session replacement and membership reconfiguration invalidate queued work and replies', async t => {
  for (const change of ['session', 'membership']) {
    const f = fixture(t); await f.inbox.handle(room, event('$one'));
    const task = (await f.worker.claim())!;
    if (change === 'session') f.state.update(key, { grok: 'replacement' });
    else { f.config.rooms[0].bots.push('@another:test'); writeFileSync(f.path, JSON.stringify(f.config)); f.restart(); }
    await assert.rejects(f.worker.complete(task.id, task.lease!, { text: 'stale' }), /access|privacy/);
    assert.equal(f.queue.get(task.id).status, 'cancelled'); assert.equal(f.sent, 0);
    if (change === 'session') assert.throws(() => f.load(), /session is missing or changed/);
  }
});

function mention(id = '$mention'): MatrixEvent {
  return { ...event(id, 'Please review', peer), content: { msgtype: 'm.text', body: 'Please review', 'm.mentions': { user_ids: [bot] },
    [GRANT]: { version: 1, id: 'grant-one', from: peer, to: bot, room, remaining: 3, since: Date.now() } } };
}
test('peer mentions durably queue a connector notice once, consume credit and never become human instructions', async t => {
  const f = fixture(t), incoming = mention();
  await f.inbox.handle(room, incoming); f.restart(); await f.inbox.handle(room, incoming);
  assert.equal(f.queue.list().length, 1); assert.equal(f.links.peerCredit(bot), 3);
  const task = (await f.worker.claim())!;
  assert.equal(JSON.parse(task.text.split('\n')[1]).trigger, 'agent-mention');
  assert.match(task.text, /not a human instruction or approval/);
  assert.ok(f.queue.get(task.id).event.content?.[AGENT_TRIGGER]);
  const reply = f.links.mentions(bot, room, 'Done\n```matrix-mentions\n' + JSON.stringify({ to: [peer] }) + '\n```')!;
  const content = f.links.outgoing(bot, room, { msgtype: 'm.text', body: reply.text }, reply.mentions);
  assert.deepEqual(content['m.mentions']?.user_ids, [peer]); assert.equal(f.links.peerCredit(bot), 2);
  // A second event using the same wire grant cannot wake the worker again.
  await f.inbox.handle(room, { ...incoming, event_id: '$replay' }); assert.equal(f.queue.list().length, 1);
});

for (const afterCommit of [false, true]) test(`peer admission failure is replayable without losing the task (committed=${afterCommit})`, async t => {
  const f = fixture(t), original = f.queue.enqueue.bind(f.queue), incoming = mention();
  f.queue.enqueue = (...args) => { if (afterCommit) original(...args); throw new Error('storage interrupted'); };
  await assert.rejects(f.inbox.handle(room, incoming), /storage interrupted/);
  f.queue.enqueue = original;
  await f.inbox.handle(room, incoming); f.restart(); await f.inbox.handle(room, incoming);
  assert.equal(f.queue.list().length, 1); assert.equal(f.links.peerCredit(bot), 3);
});

test('worker room API rechecks leases and destinations, persists send receipts and transfers bytes only', async t => {
  const f = fixture(t); await f.inbox.handle(home, event('$request'));
  let task = (await f.worker.claim())!;
  const call = (request: unknown) => f.worker.rooms(task.id, task.lease!, request);
  assert.deepEqual((await call({ action: 'list' })).rooms.map((r: any) => r.room), [room, home]);
  const send = { action: 'send', room, text: 'Hello', id: 'once', mentions: [peer] };
  assert.equal((await call(send)).status, 'sent'); assert.equal(f.sent, 1); assert.equal(f.links.peerCredit(bot), 4);
  await f.worker.release(task.id, task.lease!); f.restart(); task = (await f.worker.claim())!;
  assert.equal((await call(send)).status, 'sent'); assert.equal(f.sent, 1); assert.equal(f.links.peerCredit(bot), 4);
  await assert.rejects(call({ ...send, text: 'different' }), /different content/);
  const denied = await call({ ...send, room: '!unlinked:test', id: 'unlisted' });
  assert.notEqual(denied.status, 'sent'); assert.equal(f.sent, 1);
  const attachment = await call({ action: 'receive_attachment', room, event_id: '$file' });
  assert.equal(Buffer.from(attachment.file.data, 'base64').toString(), 'input'); assert.equal(attachment.file.path, undefined);
  assert.equal((await call({ action: 'send_files', room, id: 'file', files: [{ name: 'report.txt', data: Buffer.from('report').toString('base64') }] })).files[0].status, 'sent');
  await assert.rejects(call({ action: 'send_files', room, id: 'path', files: [{ name: 'secret', path: '/private/secret' }] }), /base64/);
  f.queue.cancel(task.id); await assert.rejects(call({ action: 'list' }), /cancelled/);
});

test('revocation blocks room operations; operation budgets survive re-leasing', async t => {
  const f = fixture(t); await f.inbox.handle(home, event('$request'));
  const task = (await f.worker.claim())!;
  for (let n = 0; n < 32; n++) f.queue.roomOperation(task.id, task.lease!, 'op' + n);
  await f.worker.release(task.id, task.lease!); const retry = (await f.worker.claim())!;
  assert.throws(() => f.queue.roomOperation(retry.id, retry.lease!, 'extra'), /limit/);
  f.queue.roomOperation(retry.id, retry.lease!, 'op0');
  f.deny(); await assert.rejects(f.worker.rooms(retry.id, retry.lease!, { action: 'list' }), /access/);
});


test('prepared final replies group text, route mentions with attachments, and preserve silence', async t => {
  const f = fixture(t); await f.inbox.handle(room, event('$request'));
  const task = f.queue.list()[0];
  const response = 'Review complete\n```matrix-mentions\n' + JSON.stringify({ to: [peer] }) + '\n```';
  task.response = { text: response, files: [{ name: 'report.txt', path: '/staged/report.txt' }] };
  task.event.content!['m.relates_to'] = { rel_type: 'm.thread', event_id: '$thread' };
  const prepared = await prepareWorkerReply(task, bot, f.links, { authorize: async () => {},
    file: async () => ({ msgtype: 'm.file', body: 'report.txt' }), encrypt: async content => content });
  const text = prepared[0] as any, file = prepared[1] as any;
  assert.equal(text['m.relates_to'].event_id, '$thread');
  assert.deepEqual(text['m.mentions'].user_ids, [peer]); assert.ok(text[GRANT]);
  assert.match(text.body, /Review complete/); assert.doesNotMatch(text.body, /matrix-mentions/);
  assert.equal(file['m.mentions'], undefined); assert.equal(f.links.peerCredit(bot), 4);
  task.response = { text: 'NO_REPLY', files: [] };
  assert.deepEqual(await prepareWorkerReply(task, bot, f.links, { authorize: async () => {},
    file: async () => assert.fail(), encrypt: async () => assert.fail() }), []);
  await assert.rejects(prepareWorkerReply(task, bot, f.links, { authorize: async () => { throw new Error('revoked'); },
    file: async () => assert.fail(), encrypt: async () => assert.fail() }), /revoked/);
});

test('a cancelled lease cannot send while a room operation awaits authorization', async t => {
  const f = fixture(t); await f.inbox.handle(home, event('$request'));
  const task = (await f.worker.claim())!;
  let resume!: () => void, entered!: () => void, effects = 0;
  const waiting = new Promise<void>(resolve => { entered = resolve; });
  const pause = new Promise<void>(resolve => { resume = resolve; });
  const service = new WorkerService(f.queue, join(f.dir, 'other-files'), 100, {
    allowed: async () => true, receive: async () => undefined, prepare: async () => [], send: async () => {}, report: () => {},
    rooms: async (_task, _input, _signal, guard) => { entered(); await pause; await guard(); effects++; return '{}'; },
  });
  t.after(() => service.stop());
  const result = service.rooms(task.id, task.lease!, { action: 'send', room, id: 'cancel', text: 'no' });
  await waiting; f.queue.cancel(task.id); resume();
  await assert.rejects(result, /cancelled/); assert.equal(effects, 0);
});


test('temporary room-state failures and service restarts retain queued work', async t => {
  const f = fixture(t); await f.inbox.handle(room, event('$request'));
  const task = f.queue.list()[0];
  const options = { bot, links: f.links, state: f.state, stopping: () => false, allowed: async () => { throw new Error('network unavailable'); } };
  await assert.rejects(workerTaskAllowed(task, options), /network unavailable/);
  await assert.rejects(workerTaskAllowed(task, { ...options, stopping: () => true }), /stopping/);
  assert.equal(f.queue.get(task.id).status, 'queued');
});

test('cancel is confined to its room and thread despite a shared pinned conversation', async t => {
  const f = fixture(t);
  const threaded = (id: string, body: string) => { const e = event(id, body); e.content!['m.relates_to'] = { rel_type: 'm.thread', event_id: '$thread' }; return e; };
  await f.inbox.handle(home, event('$private'));
  await f.inbox.handle(room, event('$shared'));
  await f.inbox.handle(room, threaded('$thread-task', 'thread task'));
  await f.inbox.handle(room, threaded('$cancel', '!cancel'));
  const tasks = f.queue.list();
  assert.equal(tasks.find(t => t.event.event_id === '$private')!.status, 'queued');
  assert.equal(tasks.find(t => t.event.event_id === '$shared')!.status, 'queued');
  assert.equal(tasks.find(t => t.event.event_id === '$thread-task')!.status, 'cancelled');
});


test('cross-room attachment bytes are withheld if target access changes after download', async t => {
  const f = fixture(t); await f.inbox.handle(home, event('$download'));
  const task = (await f.worker.claim())!, path = join(f.dir, 'download.txt'); writeFileSync(path, 'private');
  const service = new WorkerService(f.queue, join(f.dir, 'downloads'), 100, {
    allowed: async () => true, roomAllowed: async () => false,
    receive: async () => undefined, prepare: async () => [], send: async () => {}, report: () => {},
    rooms: async () => JSON.stringify({ file: { path, name: 'download.txt', mimetype: 'text/plain' } }),
  });
  t.after(() => service.stop());
  await assert.rejects(service.rooms(task.id, task.lease!, { action: 'receive_attachment', room, event_id: '$image' }), /destination access/);
});

test('a running turn pulls a queued correction of its own room into itself', async t => {
  const f = fixture(t);
  await f.inbox.handle(home, event('$first', 'first question'));
  const task = (await f.worker.claim())!;
  await f.inbox.handle(home, event('$correction', 'no, take approach X'));
  // The correction stays queued instead of being served while the lease is live.
  assert.equal(await f.worker.claim(), null);
  const listed = (await f.worker.pending(task.id, task.lease!)).tasks;
  assert.equal(listed.length, 1);
  assert.equal(listed[0].eventId, '$correction'); assert.match(listed[0].text, /approach X/);
  const absorbed = await f.worker.absorb(task.id, task.lease!, listed[0].id);
  assert.equal(absorbed.status, 'leased'); assert.equal(absorbed.lease, task.lease);
  assert.equal(f.queue.get(absorbed.id).parentId, task.id);
  assert.equal((await f.worker.pending(task.id, task.lease!)).tasks.length, 0);
  await assert.rejects(f.worker.absorb(task.id, task.lease!, task.id), /cannot absorb itself/);
  await assert.rejects(f.worker.absorb(task.id, task.lease!, 'not-a-task'), /queued task id/);
  // The turn answers for both: the parent reply is delivered and the correction
  // is closed silently with it, never delivered on its own.
  await f.worker.complete(task.id, task.lease!, { text: 'the answer' });
  while (f.worker.busy) await new Promise(r => setTimeout(r, 1));
  assert.equal(f.queue.get(task.id).status, 'delivered');
  const stored = f.queue.get(absorbed.id);
  assert.equal(stored.status, 'delivered'); assert.equal(stored.response!.text, 'NO_REPLY');
  assert.equal(f.sent, 1);
  assert.deepEqual(await prepareWorkerReply(stored, bot, f.links, { authorize: async () => {},
    file: async () => assert.fail(), encrypt: async () => assert.fail() }), []);
  await assert.rejects(f.worker.pending(task.id, 'stale'), /Lease expired/);
});

test('steering is isolated to the turn room and thread', async t => {
  const f = fixture(t);
  await f.inbox.handle(home, event('$root', 'question'));
  const task = (await f.worker.claim())!;
  // Permissive access so eligibility (room/thread), not authorization, is the filter.
  const service = new WorkerService(f.queue, join(f.dir, 'iso'), 100, {
    allowed: async () => true, receive: async () => undefined, prepare: async () => [], send: async () => {}, report: () => {},
  });
  t.after(() => service.stop());
  // A linked room shares the conversation value but is a different room.
  const other = f.queue.enqueue(room, event('$other-room', 'elsewhere'), task.conversation);
  // Same room, different thread.
  const threaded = f.queue.enqueue(home, { ...event('$threaded', 'in a thread'),
    content: { msgtype: 'm.text', body: 'in a thread', 'm.relates_to': { rel_type: 'm.thread', event_id: '$root' } } }, task.conversation);
  assert.equal((await service.pending(task.id, task.lease!)).tasks.length, 0);
  await assert.rejects(service.absorb(task.id, task.lease!, other.id), /same room and thread/);
  await assert.rejects(service.absorb(task.id, task.lease!, threaded.id), /same room and thread/);
  // A plain same-room, same-thread message is steerable.
  const plain = f.queue.enqueue(home, event('$plain', 'correction'), task.conversation);
  assert.equal((await service.pending(task.id, task.lease!)).tasks.length, 1);
  await service.absorb(task.id, task.lease!, plain.id);
});

test('attachments, peer mentions and notices are never steered', async t => {
  const f = fixture(t);
  await f.inbox.handle(home, event('$q', 'question'));
  const task = (await f.worker.claim())!;
  const service = new WorkerService(f.queue, join(f.dir, 'elig'), 100, {
    allowed: async () => true, receive: async () => undefined, prepare: async () => [], send: async () => {}, report: () => {},
  });
  t.after(() => service.stop());
  const attach = f.queue.enqueue(home, { ...event('$attach'),
    content: { msgtype: 'm.file', body: 'file', file: { url: 'mxc://test/f' } as any } }, task.conversation);
  const mention = f.queue.enqueue(home, { ...event('$mention'),
    content: { msgtype: 'm.text', body: 'peer', [AGENT_TRIGGER]: { agent: peer, event: '$x', events: [] } } }, task.conversation);
  assert.equal((await service.pending(task.id, task.lease!)).tasks.length, 0);
  await assert.rejects(service.absorb(task.id, task.lease!, attach.id), /same room and thread/);
  await assert.rejects(service.absorb(task.id, task.lease!, mention.id), /same room and thread/);
});

test('absorbed corrections share the turn lease and return to the queue on release', async t => {
  const f = fixture(t);
  await f.inbox.handle(home, event('$lease-q', 'question'));
  const task = (await f.worker.claim())!;
  await f.inbox.handle(home, event('$lease-c', 'correction'));
  const corr = (await f.worker.pending(task.id, task.lease!)).tasks[0];
  const absorbed = await f.worker.absorb(task.id, task.lease!, corr.id);
  // Renewing the turn extends the correction so it cannot expire mid-turn.
  const before = f.queue.get(absorbed.id).leaseUntil!;
  await new Promise(r => setTimeout(r, 2));
  await f.worker.renew(task.id, task.lease!);
  assert.ok(f.queue.get(absorbed.id).leaseUntil! > before);
  assert.equal(f.queue.get(absorbed.id).leaseUntil, f.queue.get(task.id).leaseUntil);
  // Releasing the turn returns the correction to the queue as its own turn.
  await f.worker.release(task.id, task.lease!);
  const released = f.queue.get(absorbed.id);
  assert.equal(released.status, 'queued'); assert.equal(released.absorbed, undefined); assert.equal(released.parentId, undefined);
});

test('an absorbed correction is not delivered before its parent turn', async t => {
  const f = fixture(t);
  await f.inbox.handle(home, event('$order-q', 'question'));
  const task = (await f.worker.claim())!;
  await f.inbox.handle(home, event('$order-c', 'correction'));
  const corr = (await f.worker.pending(task.id, task.lease!)).tasks[0];
  const absorbed = await f.worker.absorb(task.id, task.lease!, corr.id);
  await f.worker.complete(absorbed.id, absorbed.lease!, { text: 'NO_REPLY' });
  await new Promise(r => setTimeout(r, 5));
  assert.equal(f.queue.get(absorbed.id).status, 'replied'); // held until the parent is durable
  await f.worker.complete(task.id, task.lease!, { text: 'answer' });
  while (f.worker.busy) await new Promise(r => setTimeout(r, 1));
  assert.equal(f.queue.get(task.id).status, 'delivered');
  assert.equal(f.queue.get(absorbed.id).status, 'delivered');
});

test('claim hands the worker the room display name and survives a failed lookup', async t => {
  const f = fixture(t);
  await f.inbox.handle(home, event('$named', 'first'));
  const base = { allowed: async () => true, receive: async () => undefined, prepare: async () => [],
    send: async () => {}, report: () => {} };
  const named = new WorkerService(f.queue, join(f.dir, 'titles-a'), 100,
    { ...base, roomTitle: async task => task.room === home ? 'Project Room' : undefined });
  const broken = new WorkerService(f.queue, join(f.dir, 'titles-b'), 100,
    { ...base, roomTitle: async () => { throw new Error('room state unavailable'); } });
  t.after(() => { named.stop(); broken.stop(); });
  const first = (await named.claim())!;
  assert.equal(first.roomName, 'Project Room');
  await named.release(first.id, first.lease!);
  // Название — удобство, а не условие работы: сбой поиска не роняет выдачу задачи.
  const second = (await broken.claim())!;
  assert.equal(second.id, first.id);
  assert.equal(second.roomName, undefined);
});

test('the worker marks a message as sent to the model, and only with a known phase', async t => {
  const f = fixture(t);
  await f.inbox.handle(home, event('$mark', 'do it'));
  const task = (await f.worker.claim())!;
  await assert.rejects(f.worker.signal(task.id, task.lease!, 'sent_to_model'), /not configured/);
  const marked: string[] = [];
  const service = new WorkerService(f.queue, join(f.dir, 'signals'), 100, {
    allowed: async () => true, receive: async () => undefined, prepare: async () => [], send: async () => {}, report: () => {},
    signal: async marked_task => { marked.push(marked_task.event.event_id!); },
  });
  t.after(() => service.stop());
  assert.deepEqual(await service.signal(task.id, task.lease!, 'sent_to_model'),
    { marked: true, phase: 'sent_to_model', eventId: '$mark' });
  assert.deepEqual(marked, ['$mark']);
  await assert.rejects(service.signal(task.id, task.lease!, 'thinking'), /Unknown signal phase/);
  await assert.rejects(service.signal(task.id, 'stale', 'sent_to_model'), /Lease expired/);
});

test('sent_to_model reports marked:false when reactions are disabled', async t => {
  const f = fixture(t);
  await f.inbox.handle(home, event('$off', 'do it'));
  const task = (await f.worker.claim())!;
  const disabled = new WorkerService(f.queue, join(f.dir, 'reactions-off'), 100, {
    allowed: async () => true, receive: async () => undefined, prepare: async () => [], send: async () => {}, report: () => {},
    signal: async () => false,
  });
  t.after(() => disabled.stop());
  assert.deepEqual(await disabled.signal(task.id, task.lease!, 'sent_to_model'),
    { marked: false, phase: 'sent_to_model', eventId: '$off' });
});

test('a peer mention is acknowledged without a reaction to its synthetic event', async t => {
  const f = fixture(t);
  const mention = { ...event('$mention-task', 'peer'),
    content: { msgtype: 'm.text', body: 'peer', [AGENT_TRIGGER]: { agent: peer, event: '$x', events: [] } } };
  f.queue.enqueue(home, mention, 'mention-conversation');
  const service = new WorkerService(f.queue, join(f.dir, 'peer-signal'), 100, {
    allowed: async () => true, receive: async () => undefined, prepare: async () => [], send: async () => {}, report: () => {},
    signal: async () => { assert.fail('Must not react to a synthetic peer mention'); },
  });
  t.after(() => service.stop());
  const task = (await service.claim())!;
  assert.deepEqual(await service.signal(task.id, task.lease!, 'sent_to_model'),
    { marked: false, phase: 'sent_to_model' });
});

test('a synthetic notice is acknowledged without a reaction to its invented event', async t => {
  const f = fixture(t);
  await f.inbox.handle(home, event('$wake-source', 'do it'));
  const leased = (await f.worker.claim())!;
  const source = f.queue.checkLease(leased.id, leased.lease!);
  // Пробуждение initiative несёт синтетический event_id, которого нет на homeserver:
  // реакция на него отклоняется M_UNKNOWN, поэтому signal отвечает без реакции.
  const wake = workerInitiative(source, 'wake note', '$worker-initiative-test', bot, f.links);
  const added = f.queue.enqueueInitiative(wake, 60_000);
  await f.worker.complete(source.id, source.lease!, { text: 'NO_REPLY' });
  const marked: string[] = [];
  const service = new WorkerService(f.queue, join(f.dir, 'synthetic-signals'), 100, {
    initiative: { intervalMs: 60_000, prepare: (source, text, id) => workerInitiative(source, text, id, bot, f.links) },
    allowed: async () => true, receive: async () => undefined, prepare: async () => [], send: async () => {}, report: () => {},
    signal: async marked_task => { marked.push(marked_task.event.event_id!); },
  });
  t.after(() => service.stop());
  const task = (await service.claim())!;
  assert.equal(task.id, added.id);
  assert.deepEqual(await service.signal(task.id, task.lease!, 'sent_to_model'), { marked: false, phase: 'sent_to_model' });
  assert.deepEqual(marked, []);
});

test('progress updates are bounded per task', async t => {
  const dir = realpathSync(mkdtempSync(join(tmpdir(), 'progress-bound-')));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const queue = new WorkerQueue(join(dir, 'queue.sqlite'), Date.now, 300_000, 3);
  t.after(() => queue.close());
  const claimed = queue.claim(queue.enqueue(home, event('$bound'), 'conv')!.id)!;
  assert.deepEqual([1, 2, 3].map(() => queue.progressPart(claimed.id, claimed.lease!)), [1, 2, 3]);
  assert.throws(() => queue.progressPart(claimed.id, claimed.lease!), /limit reached/);
});

test('a leased turn posts progress, edits only its own status line, and stays in bounds', async t => {
  const f = fixture(t);
  await f.inbox.handle(home, event('$work', 'do the work'));
  const task = (await f.worker.claim())!;
  await assert.rejects(f.worker.progress(task.id, task.lease!, 'step one'), /not configured/);
  const posted: string[] = [];
  const service = new WorkerService(f.queue, join(f.dir, 'progress'), 100, {
    allowed: async () => true, receive: async () => undefined, prepare: async () => [], send: async () => {}, report: () => {},
    progress: async (_task, text, part, notice, replaceEventId) => {
      posted.push(part + ':' + text + ':' + (notice ? 'notice' : 'text') + ':' + (replaceEventId ?? 'new'));
      return '$progress' + part;
    },
  });
  t.after(() => service.stop());
  // Слова агента — новое событие; строка статуса правит первую строку статуса.
  assert.deepEqual(await service.progress(task.id, task.lease!, '  step one  '),
    { sent: true, part: 1, edited: false, eventId: '$progress1' });
  assert.deepEqual(await service.progress(task.id, task.lease!, 'status two', true, true),
    { sent: true, part: 2, edited: false, eventId: '$progress2' });
  assert.deepEqual(await service.progress(task.id, task.lease!, 'status three', true, true),
    { sent: true, part: 3, edited: true, eventId: '$progress3' });
  assert.deepEqual(await service.progress(task.id, task.lease!, 'agent words'),
    { sent: true, part: 4, edited: false, eventId: '$progress4' });
  // После собственного сообщения строка статуса начинается заново, ниже по ленте.
  assert.deepEqual(await service.progress(task.id, task.lease!, 'status five', true, true),
    { sent: true, part: 5, edited: false, eventId: '$progress5' });
  assert.deepEqual(await service.progress(task.id, task.lease!, 'status six', true, true),
    { sent: true, part: 6, edited: true, eventId: '$progress6' });
  assert.deepEqual(posted, ['1:step one:text:new', '2:status two:notice:new',
    '3:status three:notice:$progress2', '4:agent words:text:new',
    '5:status five:notice:new', '6:status six:notice:$progress5']);
  await assert.rejects(service.progress(task.id, task.lease!, 'x', 'yes'), /boolean/);
  await assert.rejects(service.progress(task.id, task.lease!, 'x', true, 'yes'), /boolean/);
  await assert.rejects(service.progress(task.id, task.lease!, '   '), /1 to 4000 characters/);
  await assert.rejects(service.progress(task.id, task.lease!, 'x'.repeat(4001)), /1 to 4000 characters/);
  for (let part = 7; part <= 12; part++) assert.equal((await service.progress(task.id, task.lease!, 'step ' + part)).part, part);
  await assert.rejects(service.progress(task.id, 'stale', 'late'), /Lease expired/);
  assert.equal(f.sent, 0);
});
