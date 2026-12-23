import type { State } from './state.js';

type Transport = {
  send: (room: string, eventId: string, key: string) => Promise<string>;
};

type Target = { room: string; eventId: string };

export const THINKING_KEY = '👀';
export const COMPLETED_KEY = '⬜';

// Turn markers are history: the connector only ever adds reactions and never
// redacts them. 👀 records that a human message reached the model; ⬜ records
// that the turn's final reply was delivered. A later turn adds new markers
// without touching the old ones, so nothing is tracked for removal and a
// restart has no cleanup to replay.
export class TurnReaction {
  // A new turn invalidates sends still waiting on access checks or delivery,
  // so a stale ⬜ cannot land after the next task started. It never retracts
  // a reaction that already reached the room.
  private revision = 0;
  private tail: Promise<void> = Promise.resolve();
  constructor(private state: State, private bot: string, private transport: Transport, private home?: string) {}

  rememberReply(room: string, eventId: string) {
    if (room === this.home) this.state.saveHomeReply(this.bot, { room, eventId });
  }

  private serialize(action: () => Promise<void>): Promise<void> {
    const task = this.tail.then(action);
    this.tail = task.catch(() => {});
    return task;
  }

  // An already-placed annotation is success: a repeated signal or a mirrored home
  // marker must not turn a prior 👀/⬜ into a failure that retries storm the server.
  private async mark(room: string, eventId: string, key: string): Promise<void> {
    try { await this.transport.send(room, eventId, key); }
    catch (error) {
      if ((error as { errcode?: string })?.errcode !== 'M_DUPLICATE_ANNOTATION') throw error;
    }
  }

  started(): Promise<void> {
    ++this.revision;
    return this.serialize(async () => {});
  }

  thinking(room: string, eventId: string, allowed: (room: string) => Promise<boolean>): Promise<void> {
    const revision = this.revision;
    return this.serialize(async () => {
      if (revision !== this.revision || !(await allowed(room)) || revision !== this.revision) return;
      await this.mark(room, eventId, THINKING_KEY);
    });
  }

  completed(room: string, eventId: string, allowed: (room: string) => Promise<boolean>): Promise<void> {
    this.rememberReply(room, eventId);
    const revision = this.revision;
    return this.serialize(async () => {
      const home = this.state.homeReply(this.bot);
      const targets: Target[] = [{ room, eventId }];
      if (home && home.room === this.home && home.room !== room) targets.push(home);
      for (const target of targets) {
        if (revision !== this.revision) break;
        if (!(await allowed(target.room))) continue;
        if (revision !== this.revision) break;
        await this.mark(target.room, target.eventId, COMPLETED_KEY);
      }
    });
  }
}
