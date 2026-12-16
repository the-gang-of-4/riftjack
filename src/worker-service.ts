import { diagnosticOperation } from './diagnostics.js';
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, join, relative } from 'node:path';
import { createHash } from 'node:crypto';
import { WorkerError, WorkerQueue, type WorkerTask, type WorkerFile } from './worker-queue.js';
import { NOTICE } from './bridge.js';
import { readOutgoing, safeName, type IncomingAttachment } from './media.js';

// Сообщение, на которое отвечает собеседник: без него реплай на картинку или на
// чужую реплику приходит агенту голым текстом без предмета разговора.
export type WorkerReplyContext = { eventId: string; sender?: string; msgtype?: string; body?: string };

export type WorkerTransport = {
  initiative?: { intervalMs: number; prepare: (source: WorkerTask, text: string, eventId: string) => WorkerTask };
  allowed: (task: WorkerTask) => Promise<boolean>;
  receive: (task: WorkerTask) => Promise<IncomingAttachment | undefined>;
  transcribe?: (file: IncomingAttachment, signal: AbortSignal) => Promise<IncomingAttachment>;
  prepare: (task: WorkerTask) => Promise<unknown[]>;
  send: (task: WorkerTask, transaction: string, encrypted: unknown) => Promise<string | void>;
  started?: () => Promise<void>;
  completed?: (task: WorkerTask, eventId: string) => Promise<void>;
  prompt?: (task: WorkerTask) => string;
  prompted?: () => void;
  roomAllowed?: (task: WorkerTask, room: string) => Promise<boolean>;
  rooms?: (task: WorkerTask, request: unknown, signal: AbortSignal, guard: () => Promise<void>, outbox: string) => Promise<string>;
  progress?: (task: WorkerTask, text: string, part: number, notice: boolean, replaceEventId?: string) => Promise<string | void>;
  roomTitle?: (task: WorkerTask) => Promise<string | undefined>;
  replyContext?: (task: WorkerTask, eventId: string) => Promise<WorkerReplyContext | undefined>;
  signal?: (task: WorkerTask) => Promise<void>;
  report: (error: unknown) => void;
};
export class WorkerService {
  private delivering = false;
  private stopped = false;
  private controller = new AbortController();
  private downloads = new Map<string, Promise<IncomingAttachment>>();
  constructor(readonly queue: WorkerQueue, private files: string, readonly maxBytes: number, private transport: WorkerTransport) {}
  get busy() { return this.delivering; }
  stop() { this.stopped = true; this.controller.abort(); }
  private async allowed(task: WorkerTask) {
    if (this.stopped) throw new WorkerError(503, 'Connector is stopping.');
    const allowed = (!task.initiative || !!this.transport.initiative) && await diagnosticOperation({ operation: 'worker.authorize', task: task.id, taskAttempt: task.attempt }, () => this.transport.allowed(task));
    if (this.stopped) throw new WorkerError(503, 'Connector is stopping.');
    if (!allowed) {
      this.queue.cancel(task.id);
      throw new WorkerError(403, 'Task access or room privacy changed.');
    }
  }
  async initiate(sourceId: string, input: unknown) {
    const option = this.transport.initiative;
    if (!option || !Number.isSafeInteger(option.intervalMs) || option.intervalMs < 60_000) {
      throw new WorkerError(403, 'Worker initiative is disabled by the owner.');
    }
    if (!input || typeof input !== 'object' || Array.isArray(input)) throw new WorkerError(400, 'Expected an initiative request.');
    const { id, text } = input as { id?: unknown; text?: unknown };
    if (Object.keys(input).some(key => !['id', 'text'].includes(key)) ||
        typeof id !== 'string' || !/^[A-Za-z0-9_-]{1,80}$/.test(id) ||
        typeof text !== 'string' || !text.trim() || text.length > 16_000) {
      throw new WorkerError(400, 'Supply an initiative id (1-80 letters, digits, _ or -) and text (1-16000 characters).');
    }
    const source = this.queue.get(sourceId);
    await this.allowed(source);
    const eventId = '$worker-initiative-' + createHash('sha256').update(JSON.stringify([source.conversation, id])).digest('hex');
    const task = option.prepare(source, text, eventId);
    // The destination is the conversation's home, which may differ from the
    // source task's shared room. Revalidate both after asynchronous checks.
    if (!(await diagnosticOperation({ operation: 'worker.authorize', task: task.id, taskAttempt: task.attempt }, () => this.transport.allowed(task)))) throw new WorkerError(403, 'Worker initiative destination is no longer allowed.');
    await this.allowed(source);
    const accepted = this.queue.enqueueInitiative(task, option.intervalMs);
    return { id: accepted.id, status: accepted.status, conversation: accepted.conversation };
  }
  async claim(signal?: AbortSignal) {
    signal?.throwIfAborted();
    const candidate = this.queue.candidate();
    if (candidate) {
      try { await this.allowed(candidate); }
      catch (error) { if (error instanceof WorkerError && error.status === 403) return null; throw error; }
      signal?.throwIfAborted();
      const task = this.queue.claim(candidate.id);
      if (!task) return null;
      try {
        try { await diagnosticOperation({ operation: 'worker.started', task: task.id, taskAttempt: task.attempt }, async () => { await this.transport.started?.(); }); } catch (error) { this.transport.report(error); }
        signal?.throwIfAborted();
        await this.allowed(task);
        signal?.throwIfAborted();
        this.queue.checkLease(task.id, task.lease!);
        if (task.prompt === undefined && this.transport.prompt) {
          task.prompt = this.queue.cachePrompt(task.id, task.lease!, this.transport.prompt(task));
          this.transport.prompted?.();
        }
        // A room's display name is what the human calls it, while the worker only
        // ever sees ids; resolve it here (the transport caches) and hand it over.
        let roomName: string | undefined;
        try { roomName = await this.transport.roomTitle?.(task); } catch (error) { this.transport.report(error); }
        const inReplyTo = (task.event.content?.['m.relates_to'] as { 'm.in_reply_to'?: { event_id?: unknown } } | undefined)?.['m.in_reply_to']?.event_id;
        let replyTo: WorkerReplyContext | undefined;
        if (typeof inReplyTo === 'string' && inReplyTo && this.transport.replyContext) {
          try { replyTo = await this.transport.replyContext(task, inReplyTo); } catch (error) { this.transport.report(error); }
        }
        this.queue.checkLease(task.id, task.lease!);
        return { id: task.id, room: task.room, type: task.context?.type ?? 'private', agents: task.context?.agents ?? [], conversation: task.conversation, sender: task.event.sender,
          text: task.prompt ?? task.event.content?.body ?? '', hasAttachment: !!task.event.content?.file,
          lease: task.lease, leaseUntil: task.leaseUntil, attempt: task.attempt,
          ...(roomName && { roomName }), ...(replyTo && { replyTo }) };
      } catch (error) {
        // The worker never received this lease. Do not block its next poll
        // until expiry, or overwrite cancellation/a lease issued meanwhile.
        try { this.queue.release(task.id, task.lease!); }
        catch (releaseError) {
          if (!(releaseError instanceof WorkerError && releaseError.status === 409)) {
            throw new AggregateError([error, releaseError], 'Worker claim failed and its lease could not be released');
          }
        }
        throw error;
      }
    }
    return null;
  }
  async status(id: string) {
    const task = this.queue.get(id); await this.allowed(task);
    return { id, status: task.status, leaseUntil: task.leaseUntil, attempt: task.attempt };
  }
  async renew(id: string, lease: string) {
    await this.allowed(this.queue.checkLease(id, lease));
    return { leaseUntil: this.queue.renew(id, lease).leaseUntil };
  }
  async release(id: string, lease: string) {
    await this.allowed(this.queue.checkLease(id, lease)); this.queue.release(id, lease);
    return { released: true };
  }
  async attachment(id: string, lease: string) {
    let task = this.queue.checkLease(id, lease); await this.allowed(task);
    task = this.queue.checkLease(id, lease);
    let download = this.downloads.get(id);
    if (!task.attachment && !download) {
      download = (async () => {
        let file = await diagnosticOperation({ operation: 'worker.attachment', task: task.id, taskAttempt: task.attempt }, () => this.transport.receive(task));
        this.queue.checkLease(id, lease); await this.allowed(task);
        if (!file) throw new WorkerError(404, 'This task has no attachment.');
        if (this.transport.transcribe) {
          file = await this.transport.transcribe(file, this.controller.signal);
          this.queue.checkLease(id, lease); await this.allowed(task);
        }
        this.queue.cacheAttachment(id, lease, file);
        return file;
      })();
      this.downloads.set(id, download);
      void download.finally(() => { if (this.downloads.get(id) === download) this.downloads.delete(id); }).catch(() => {});
    }
    const file = task.attachment ?? await download!;
    const data = await readOutgoing({ path: file.path, root: dirname(file.path) }, this.maxBytes);
    // Cached reads still require a live lease and current room authorization.
    this.queue.checkLease(id, lease); await this.allowed(this.queue.get(id));
    this.queue.checkLease(id, lease);
    return { name: file.name, mimetype: file.mimetype, data: data.toString('base64'),
      ...(file.transcription && { transcription: file.transcription }) };
  }
  async complete(id: string, lease: string, body: unknown) {
    if (!body || typeof body !== 'object') throw new WorkerError(400, 'Expected a reply object.');
    const { text = '', files = [] } = body as { text?: unknown; files?: unknown };
    if (typeof text !== 'string' || text.length > 40_000 || !Array.isArray(files) || files.length > 10 || (!text.trim() && !files.length)) throw new WorkerError(400, 'Supply text (up to 40,000 characters) and/or up to 10 files.');
    const task = this.queue.get(id); await this.allowed(task);
    if (!['replied', 'delivered'].includes(task.status)) this.queue.checkLease(id, lease);
    else if (task.lease !== lease) throw new WorkerError(409, 'Different task lease.');
    const stored = this.storeFiles(files);
    const accepted = this.queue.complete(id, lease, text, stored);
    void this.deliver();
    return { id, status: accepted.status }; // Accepted is distinct from Matrix delivery.
  }
  private storeFiles(files: unknown): WorkerFile[] {
    if (!Array.isArray(files) || !files.length || files.length > 10) {
      if (Array.isArray(files) && !files.length) return [];
      throw new WorkerError(400, 'Supply up to 10 files.');
    }
    let total = 0;
    const decoded = files.map(file => {
      if (!file || typeof file.name !== 'string' || !file.name || file.name.length > 255 || typeof file.data !== 'string' || (file.data.length % 4 !== 0 || !/^[A-Za-z0-9+/]*={0,2}$/.test(file.data))) throw new WorkerError(400, 'Files need a name of at most 255 characters and base64 data.');
      const data = Buffer.from(file.data, 'base64'); total += data.length;
      if (total > this.maxBytes) throw new WorkerError(413, 'Reply attachments exceed the total size limit.');
      return { name: safeName(file.name), data };
    });
    mkdirSync(this.files, { recursive: true, mode: 0o700 });
    return decoded.map(({ name, data }) => {
      const directory = join(this.files, createHash('sha256').update(data).digest('hex'));
      mkdirSync(directory, { recursive: true, mode: 0o700 });
      const path = join(directory, name);
      try { writeFileSync(path, data, { flag: 'wx', mode: 0o600 }); }
      catch (error) { if ((error as NodeJS.ErrnoException).code !== 'EEXIST') throw error; }
      return { name, path };
    });
  }
  async rooms(id: string, lease: string, input: unknown) {
    const guard = async () => {
      const current = this.queue.checkLease(id, lease);
      await this.allowed(current);
      this.queue.checkLease(id, lease);
    };
    await guard();
    if (!this.transport.rooms) throw new WorkerError(403, 'Linked room operations are not configured.');
    if (!input || typeof input !== 'object' || Array.isArray(input)) throw new WorkerError(400, 'Expected a room request.');
    let request = { ...input } as Record<string, unknown>;
    if (['send', 'send_files', 'continue_private'].includes(String(request.action))) this.queue.roomOperation(id, lease, request.id);
    if (request.action === 'send_files') {
      const files = this.storeFiles(request.files);
      request = { ...request, files: files.map(file => ({ ...file, path: relative(this.files, file.path) })) };
    }
    await guard();
    const result = JSON.parse(await this.transport.rooms(this.queue.get(id), request, this.controller.signal, guard, this.files));
    if (request.action === 'receive_attachment' && result.file) {
      const file = result.file as IncomingAttachment;
      const bytes = await readOutgoing({ path: file.path, root: dirname(file.path) }, this.maxBytes);
      await guard();
      if (typeof request.room !== 'string' || !this.transport.roomAllowed ||
          !(await this.transport.roomAllowed(this.queue.get(id), request.room))) {
        throw new WorkerError(403, 'Attachment destination access or room privacy changed.');
      }
      this.queue.checkLease(id, lease);
      return { ...result, file: { name: file.name, mimetype: file.mimetype, size: bytes.length,
        data: bytes.toString('base64'), ...(file.transcription && { transcription: file.transcription }) } };
    }
    if (request.action === 'list' || request.action === 'status') await guard();
    return result;
  }
  // Queued messages of the leased task's own conversation. Requiring the lease
  // keeps a running turn from reading rooms it is not working on.
  async pending(id: string, lease: string) {
    const parent = this.queue.checkLease(id, lease);
    await this.allowed(parent);
    const tasks = [];
    for (const task of this.queue.pendingTasks(parent.conversation)) {
      // Unlike claim, peek leaves a task alone when its room stopped being
      // allowed; cancelling it here would drop a message nobody decided to drop.
      if (task.initiative || !(await this.transport.allowed(task))) continue;
      tasks.push({ id: task.id, conversation: task.conversation, room: task.room, sender: task.event.sender,
        created: task.created, eventId: task.event.event_id, hasAttachment: !!task.event.content?.file,
        text: task.prompt ?? task.event.content?.body ?? '' });
    }
    return { conversation: parent.conversation, tasks };
  }
  async absorb(id: string, lease: string, target: unknown) {
    const parent = this.queue.checkLease(id, lease);
    await this.allowed(parent);
    if (typeof target !== 'string' || !/^[a-f0-9-]{36}$/.test(target)) throw new WorkerError(400, 'Supply the queued task id to absorb.');
    const queued = this.queue.get(target);
    if (queued.initiative) throw new WorkerError(400, 'A worker initiative cannot be absorbed.');
    if (!(await this.transport.allowed(queued))) throw new WorkerError(403, 'Task access or room privacy changed.');
    this.queue.checkLease(id, lease);
    const task = this.queue.absorb(target, parent);
    return { id: task.id, status: task.status, lease: task.lease, leaseUntil: task.leaseUntil,
      conversation: task.conversation, room: task.room, sender: task.event.sender, eventId: task.event.event_id,
      hasAttachment: !!task.event.content?.file, text: task.prompt ?? task.event.content?.body ?? '' };
  }
  // notice=true marks a machine status line rather than something the agent
  // chose to say, so clients can render the two differently.
  // replace: edit the turn's existing status line instead of adding a message.
  // An edit keeps pointing at the first event, so the room shows one live line.
  async progress(id: string, lease: string, text: unknown, notice?: unknown, replace?: unknown) {
    const task = this.queue.checkLease(id, lease);
    await this.allowed(task);
    if (typeof text !== 'string' || !text.trim() || text.length > 4000) throw new WorkerError(400, 'Supply progress text of 1 to 4000 characters.');
    if (notice !== undefined && typeof notice !== 'boolean') throw new WorkerError(400, 'The notice flag must be a boolean.');
    if (replace !== undefined && typeof replace !== 'boolean') throw new WorkerError(400, 'The replace flag must be a boolean.');
    if (!this.transport.progress) throw new WorkerError(403, 'Progress messages are not configured.');
    const part = this.queue.progressPart(id, lease);
    const anchor = replace === true ? this.queue.get(id).progressEventId : undefined;
    const eventId = await this.transport.progress(task, text.trim(), part, notice === true, anchor);
    this.queue.checkLease(id, lease);
    if (replace !== true) {
      // A message of its own closes the current status line: the next one starts
      // a fresh message below it instead of rewriting text the reader has already
      // scrolled past. It also can never be rewritten by a later step.
      this.queue.setProgressEvent(id, lease, undefined);
    } else if (!anchor && typeof eventId === 'string') {
      this.queue.setProgressEvent(id, lease, eventId);
    }
    return { sent: true, part, edited: !!anchor, ...(typeof eventId === 'string' && { eventId }) };
  }
  // The worker reports the moment a message reached the model; the connector owns
  // the only reaction vocabulary, so it decides how that is shown in the room.
  async signal(id: string, lease: string, phase: unknown) {
    const task = this.queue.checkLease(id, lease);
    await this.allowed(task);
    if (phase !== 'sent_to_model') throw new WorkerError(400, 'Unknown signal phase.');
    if (!task.event.event_id) throw new WorkerError(409, 'This task has no event to mark.');
    if (!this.transport.signal) throw new WorkerError(403, 'Activity reactions are not configured.');
    // Служебные события (restart, initiative, timer, background) живут только в
    // очереди: homeserver не знает их выдуманный id, и реакция-отношение к нему
    // отклоняется с M_UNKNOWN «Can't send relation to unknown event». Отвечаем
    // marked:false без реакции — помечать на сервере нечего.
    if (task.event.content?.[NOTICE]) return { marked: false, phase };
    await this.transport.signal(task);
    this.queue.checkLease(id, lease);
    return { marked: true, phase, eventId: task.event.event_id };
  }
  async deliver() {
    if (this.delivering || this.stopped) return;
    this.delivering = true;
    try {
      for (const pending of this.queue.list('replied')) {
        try {
          await this.allowed(pending);
          if (!pending.delivery) this.queue.prepare(pending.id, await diagnosticOperation({ operation: 'worker.prepare', task: pending.id, taskAttempt: pending.attempt }, () => this.transport.prepare(pending)));
          let task = this.queue.get(pending.id);
          while (task.status === 'replied' && task.delivery && task.delivery.next < task.delivery.events.length) {
            await this.allowed(task);
            // Check cancellation after asynchronous access checks, before sending.
            if (this.queue.get(task.id).status !== 'replied') break;
            const eventId = await diagnosticOperation({ operation: 'worker.send', task: task.id, taskAttempt: task.attempt }, () => this.transport.send(task, this.queue.transaction(task.id, task.delivery!.next), task.delivery!.events[task.delivery!.next]));
            this.queue.deliveredPart(task.id); task = this.queue.get(task.id);
            if (task.status === 'delivered' && eventId && this.transport.completed) {
              // Delivery is already durable; a reaction failure must not resend it.
              await this.allowed(task);
              await diagnosticOperation({ operation: 'worker.completed', task: task.id, taskAttempt: task.attempt }, () => this.transport.completed!(task, eventId));
            }
          }
        } catch (error) { this.transport.report(error); }
      }
    } catch (error) { this.transport.report(error); }
    finally { this.delivering = false; }
  }
}
