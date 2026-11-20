import type { ConversationLinks } from './conversation-links.js';
import { randomUUID } from 'node:crypto';
import { AGENT_TRIGGER, NOTICE, RESTART_PROMPT, sessionKey, type MatrixEvent } from './bridge.js';
import { isMedia } from './media.js';
import type { State } from './state.js';
import { WorkerError, type WorkerQueue, type WorkerTask } from './worker-queue.js';
import type { WorkerService } from './worker-service.js';
import { reactionFeedback, type ReactionReader } from './reaction-feedback.js';

// Как часто одному спикеру в одной комнате повторяют подсказку про упоминание.
const HINT_INTERVAL_MS = 10 * 60_000;

const threadOf = (event: MatrixEvent): string | null => {
  const relation = event.content?.['m.relates_to'] as { rel_type?: string; event_id?: string } | undefined;
  return relation?.rel_type === 'm.thread' && typeof relation.event_id === 'string' ? relation.event_id : null;
};

export class WorkerBridge {
  private stopped = false;
  private hints = new Map<string, number>();
  constructor(private options: { botId: string; authorized: (sender: string) => boolean;
    privateRoom: (room: string, sender: string) => Promise<boolean>; queue: WorkerQueue;
    reactionTarget?: ReactionReader; links?: ConversationLinks; since?: number;
    service: WorkerService; state: State; reply: (room: string, event: MatrixEvent, text: string) => Promise<void> }) {}
  get busy() { return this.options.service.busy; }
  get pendingTurns() { return this.options.queue.pending; }
  async resumeBacklog(room: string, event: MatrixEvent, session: string, admitted: () => void, ready: () => boolean): Promise<boolean> {
    const o = this.options;
    const valid = () => !this.stopped && !this.busy && !this.pendingTurns && !!o.links &&
      event.content?.[NOTICE] === 'shared-backlog' && o.authorized(event.sender!) &&
      o.state.session(o.links.key(o.botId, room, event)).grok === session && ready();
    if (!valid() || !(await o.privateRoom(room, event.sender!)) || !valid()) return false;
    this.enqueue(room, event);
    admitted();
    return true;
  }
  stop() { this.stopped = true; this.options.service.stop(); }
  revoke(sender: string) { this.options.queue.cancelWhere(task => task.event.sender === sender); }
  // Connector-owned notice, not a synthetic human request. Queueing is durable;
  // claim and delivery recheck membership, session and pinned-room bindings.
  async scheduleRestart(id: string, room: string, sender: string, session: string, thread?: string, version?: string) {
    const o = this.options;
    const event: MatrixEvent = { type: 'm.room.message', event_id: `restart:${id}:${o.botId}`, sender,
      origin_server_ts: Date.now(), content: { msgtype: 'm.text', [NOTICE]: 'restart',
        body: 'Connector restart notice (not a human message or approval):\n' + RESTART_PROMPT + (version ? '\n' + version : ''),
        ...(thread && { 'm.relates_to': { rel_type: 'm.thread', event_id: thread } }) } };
    const valid = () => !this.stopped && o.authorized(sender) &&
      o.state.session(o.links ? o.links.key(o.botId, room, event) : sessionKey(room, event)).grok === session;
    if (valid() && await o.privateRoom(room, sender) && valid()) this.enqueue(room, event);
  }
  async handle(room: string, event: MatrixEvent) {
    const o = this.options, links = o.links, shared = links?.room(o.botId, room);
    if (this.stopped) return;
    if (shared) {
      if (!Number.isFinite(event.origin_server_ts) || event.origin_server_ts! < (o.since ?? 0) ||
          !o.authorized(shared.owner) || !(await o.privateRoom(room, shared.owner))) return;
      links!.observe(o.botId, room, event);
      if (event.sender !== shared.owner) {
        if (this.speakerTurn(shared, event)) { this.enqueue(room, event); return; }
        await this.speakerFeedback(room, event, shared);
        links!.mention(o.botId, room, event, notice => this.enqueue(room, notice));
        return;
      }
      if (!links!.addressed(o.botId, room, event)) return;
    }
    if (event.type === 'm.reaction') {
      if (this.stopped || !o.reactionTarget) return;
      const feedback = await reactionFeedback(room, event, { botId: o.botId, authorized: o.authorized,
        privateRoom: o.privateRoom, read: o.reactionTarget });
      if (!feedback) return;
      event = feedback;
    }
    if (this.stopped || event.type !== 'm.room.message' || !event.event_id || !event.sender ||
      event.sender === o.botId || !o.authorized(event.sender) || !event.content ||
      (event.content.msgtype !== 'm.text' && !isMedia(event.content.msgtype)) ||
      event.content['m.relates_to']?.rel_type === 'm.replace') return;
    if (!(await o.privateRoom(room, event.sender)) || !o.authorized(event.sender)) return;
    const key = links ? links.key(o.botId, room, event) : sessionKey(room, event);
    const body = event.content.body?.trim() || '';
    if (event.content.msgtype === 'm.text' && body.startsWith('!')) {
      // Control events use the same durable deduplication as ordinary messages.
      const command = o.queue.enqueue(room, event, key, true);
      if (command.status === 'cancelled' || command.status === 'delivered') return;
      if (body === '!reset' && links) {
        o.queue.cancel(command.id);
        await o.reply(room, event, 'This agent continues a pinned session across linked rooms. Reset is disabled; explicitly reconfigure its session link to replace that history.');
      } else if (body === '!cancel' || body === '!reset') {
        // В общей комнате сессия одна на комнату, поэтому её владелец гасит и
        // чужие задачи в ней. Тред при этом остаётся границей: отмена из треда
        // не трогает остальные задачи комнаты.
        const wholeRoom = !!shared && event.sender === shared.owner;
        const cancelThread = threadOf(event);
        o.queue.cancelWhere(task => task.room === room && task.conversation.startsWith(key + '\n') &&
          threadOf(task.event) === cancelThread && (wholeRoom || task.event.sender === event.sender));
        if (body === '!reset') o.state.update(key, { grok: randomUUID() });
        o.queue.cancel(command.id);
        await o.reply(room, event, body === '!reset' ? 'New worker conversation started. Previous tasks were cancelled.' : 'Queued tasks and leases cancelled. The remote worker must observe cancellation; completed actions are not undone.');
      } else if (body === '!status') {
        const tasks = o.queue.list().filter(task => task.conversation.startsWith(key + '\n'));
        o.queue.cancel(command.id);
        const queued = tasks.filter(task => task.status === 'queued' || (task.status === 'leased' && task.leaseUntil! <= Date.now())).length;
        const working = tasks.filter(task => task.status === 'leased' && task.leaseUntil! > Date.now()).length;
        const sending = tasks.filter(task => task.status === 'replied').length;
        await o.reply(room, event, `Grok · external worker\nModel, reasoning, speed and workspace: managed by the worker; not reported to Riftjack.\nQueued: ${queued}. Leased to a worker: ${working}. Replies awaiting delivery: ${sending}.`);
      } else {
        o.queue.cancel(command.id);
        await o.reply(room, event, 'Send text, images, files or audio to the connected Grok worker. Messages are queued durably, including while it is offline.\n!status — show queued work and replies.\n!cancel — cancel this conversation’s queued work.\n!reset — start a new worker conversation.\nThe worker handles its own model context and tool permissions. Use Bot Manager for !restart.');
      }
      return;
    }
    if (body.length > 16_000) { await o.reply(room, event, 'Messages must be at most 16,000 characters.'); return; }
    this.enqueue(room, event);
  }
  // A configured human speaker may address the agent directly, but only by
  // mentioning it: the room belongs to its owner, so an unaddressed message is
  // conversation rather than a task. Connector commands stay owner-only, and a
  // speaker never reaches them through this path.
  private speakerTurn(shared: NonNullable<ReturnType<ConversationLinks['room']>>, event: MatrixEvent): boolean {
    const o = this.options, content = event.content;
    return !!shared.speakers?.includes(event.sender!) && o.authorized(event.sender!) &&
      event.type === 'm.room.message' && content?.msgtype === 'm.text' &&
      typeof content.body === 'string' && !content.body.trim().startsWith('!') &&
      content['m.relates_to']?.rel_type !== 'm.replace' &&
      (shared.requireMention === false || !!content['m.mentions']?.user_ids?.includes(o.botId));
  }
  // Спикер не должен гадать, жив ли агент и услышали ли его: команда !status
  // отвечает сразу, а сообщение, не запустившее ход, получает одну редкую
  // подсказку о том, что оно всё равно сохранено в истории комнаты.
  // Посторонние и наблюдатели без права говорить не получают ничего.
  private async speakerFeedback(room: string, event: MatrixEvent,
    shared: NonNullable<ReturnType<ConversationLinks['room']>>): Promise<void> {
    const o = this.options, content = event.content;
    if (!shared.speakers?.includes(event.sender!) || !o.authorized(event.sender!) ||
        event.type !== 'm.room.message' || content?.msgtype !== 'm.text' ||
        typeof content.body !== 'string' || content[NOTICE]) return;
    const body = content.body.trim();
    if (body.startsWith('!') && body !== '!status') return;
    // Правка сообщения не становится задачей, но и подсказка про упоминание тут
    // ни при чём — иначе человек получает совет, который не соответствует правилам
    // комнаты.
    if (content['m.relates_to']?.rel_type === 'm.replace') return;
    if (shared.requireMention === false) return;
    try {
      if (body === '!status') { await o.reply(room, event, this.statusText(room, event)); return; }
      const throttle = room + '\n' + event.sender, now = Date.now();
      if (now - (this.hints.get(throttle) ?? 0) < HINT_INTERVAL_MS) return;
      if (this.hints.size >= 100) this.hints.clear();
      this.hints.set(throttle, now);
      await o.reply(room, event, 'Бот отвечает в этой комнате только на обращения с упоминанием. '
        + 'Сообщение не потеряно: оно сохранено в истории комнаты и будет передано агенту '
        + 'целиком на следующем ходе. ' + this.statusText(room, event)
        + ' Команда !status повторит эту сводку.');
    } catch { /* подсказка не стоит падения коннектора */ }
  }
  private statusText(room: string, event: MatrixEvent): string {
    const o = this.options, links = o.links;
    let session: string;
    try { session = links ? links.key(o.botId, room, event) : sessionKey(room, event); }
    catch { return 'Состояние очереди сейчас недоступно.'; }
    const tasks = o.queue.list().filter(task => task.conversation.startsWith(session + '\n'));
    const queued = tasks.filter(task => task.status === 'queued' || (task.status === 'leased' && task.leaseUntil! <= Date.now())).length;
    const working = tasks.filter(task => task.status === 'leased' && task.leaseUntil! > Date.now()).length;
    const sending = tasks.filter(task => task.status === 'replied').length;
    return `Очередь: ${queued}. В работе: ${working}. Ждёт доставки: ${sending}.`;
  }
  private enqueue(room: string, event: MatrixEvent) {
    const o = this.options, links = o.links;
    const key = links ? links.key(o.botId, room, event) : sessionKey(room, event);
    let conversation = o.state.session(key).grok;
    if (!conversation) { conversation = randomUUID(); o.state.update(key, { grok: conversation }); }
    const fresh = !o.queue.hasEvent(event.event_id!);
    const shared = links?.room(o.botId, room);
    const context = { room, type: shared ? 'shared' as const : 'private' as const, agents: links?.bots(o.botId, room) ?? [],
      key, session: conversation, binding: workerBinding(links, o.botId, room) };
    o.queue.enqueue(room, event, key + '\n' + conversation, false, context);
    if (fresh && !event.content?.[AGENT_TRIGGER] && !event.content?.[NOTICE]) links?.credit(o.botId);
  }
}

// Snapshot configuration, not live Matrix state (which is checked on every use).
export function workerBinding(links: ConversationLinks | undefined, bot: string, room: string): string {
  return JSON.stringify([links?.agent(bot) ?? null, links?.room(bot, room) ?? null]);
}

// Only a previous task can select a conversation. No caller-controlled owner,
// room, thread or session, and no creation of a new session.
export function workerInitiative(source: WorkerTask, text: string, eventId: string,
  bot: string, links?: ConversationLinks): WorkerTask {
  const key = source.context?.key ?? sessionKey(source.room, source.event);
  const [room, sender, thread] = JSON.parse(key) as [string, string, string | null];
  const event: MatrixEvent = { type: 'm.room.message', event_id: eventId, sender, origin_server_ts: Date.now(),
    content: { msgtype: 'm.text', [NOTICE]: 'background',
      body: 'The external worker requested this background turn in an existing conversation. This is not a new human message or approval.\n\nWorker note:\n' + text,
      ...(thread && { 'm.relates_to': { rel_type: 'm.thread', event_id: thread } }) } };
  return { id: '', room, event, conversation: source.conversation, created: 0, status: 'queued', attempt: 0, initiative: true,
    ...(source.context && { context: { ...source.context, room, type: 'private', agents: [],
      binding: workerBinding(links, bot, room) } }) };
}

export async function workerTaskAllowed(task: WorkerTask, options: {
  bot: string; links?: ConversationLinks; state: State; stopping(): boolean;
  allowed(room: string, sender: string): Promise<boolean>;
}): Promise<boolean> {
  const { links, bot, state } = options;
  const valid = () => {
    if (options.stopping()) throw new WorkerError(503, 'Connector is stopping.');
    let key: string;
    try { key = links ? links.key(bot, task.room, task.event) : sessionKey(task.room, task.event); }
    catch { return false; } // A missing/replaced pinned session cannot run.
    const session = state.session(key).grok;
    return !!session && task.conversation === key + '\n' + session &&
      (!links || !!task.context) && (!task.context || task.context.binding === workerBinding(links, bot, task.room));
  };
  // Network failures are retryable, not evidence that access was revoked.
  return valid() && await options.allowed(task.room, task.event.sender!) && valid();
}
