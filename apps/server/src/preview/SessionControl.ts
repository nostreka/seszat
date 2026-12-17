import { PreviewAutomationControlReason } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

export class BrowserControlInterrupted extends Schema.TaggedError<BrowserControlInterrupted>()(
  "BrowserControlInterrupted",
  {
    message: Schema.String.pipe(
      Schema.withConstructorDefault(
        Effect.succeed("Browser control changed. Refresh the snapshot before trying again."),
      ),
    ),
    reason: PreviewAutomationControlReason.pipe(
      Schema.withConstructorDefault(Effect.succeed("interrupted" as const)),
    ),
  },
) {}

const settle = (work: Promise<unknown>) =>
  work.then(
    () => undefined,
    () => undefined,
  );

const privateAgent = Symbol("private agent");

/** Reserves control immediately, but drains running work before the new owner can act. */
export class SessionControl {
  readonly agentId: string | null;
  /** Owning conversation root agent id for shared server tabs; null keeps single-id matching. */
  readonly rootAgentId: string | null;
  private readonly onGenerationChange: () => void;
  private tail: Promise<unknown> = Promise.resolve();
  private latestHuman: {
    entry: { viewerId: string; key: string; input: unknown; run: (input: never) => Promise<void> };
    result: Promise<void>;
  } | null = null;
  private pending: Promise<void> = Promise.resolve();
  private readonly handoff = new Set<Promise<void>>();
  private owner: string | typeof privateAgent | null = null;
  private epoch = 0;
  private privacyEpoch = 0;
  private privateControl = false;
  private humanHold = false;
  private readonly lifetime = new AbortController();

  constructor(
    agentId: string | null,
    onGenerationChange: () => void = () => {},
    rootAgentId: string | null = null,
  ) {
    this.agentId = agentId;
    this.rootAgentId = rootAgentId;
    this.onGenerationChange = onGenerationChange;
  }

  get controller() {
    return this.owner;
  }

  get generation() {
    return this.epoch;
  }

  get isPrivate() {
    return this.privateControl;
  }

  get isHumanHeld() {
    return this.humanHold;
  }

  get isPrivateAgent() {
    return this.owner === privateAgent;
  }

  get signal() {
    return this.lifetime.signal;
  }

  get privacyGeneration() {
    return this.privacyEpoch;
  }

  private enqueue<A>(run: () => Promise<A>): Promise<A> {
    this.latestHuman = null;
    const result = this.tail.then(run);
    this.tail = result.then(
      () => this.pending,
      () => this.pending,
    );
    return result;
  }

  /** An action can respond before its navigation commits, while later actions still wait. */
  track(work: Promise<unknown>) {
    this.pending = Promise.all([this.pending, settle(work)]).then(() => undefined);
  }

  /** Viewer input stays responsive, but control handoffs still drain its navigations. */
  trackUntilHandoff(work: Promise<unknown>) {
    const settled = settle(work).finally(() => {
      this.handoff.delete(settled);
    });
    this.handoff.add(settled);
  }

  private assertOpen() {
    if (this.signal.aborted)
      throw new BrowserControlInterrupted({
        message: "This browser tab is closed.",
        reason: "closed",
      });
  }

  private changeOwner(owner: typeof this.owner, invalidateRefs = true) {
    this.latestHuman = null;
    this.owner = owner;
    this.epoch++;
    if (invalidateRefs) this.onGenerationChange();
  }

  private async action<A>(allowed: () => boolean, run: () => Promise<A>, deadlineMs?: number) {
    this.assertOpen();
    if (!allowed())
      throw new BrowserControlInterrupted({ message: "You do not control this browser tab." });
    const epoch = this.epoch;
    return this.enqueue(async () => {
      this.assertOpen();
      if (epoch !== this.epoch || !allowed()) throw new BrowserControlInterrupted();
      if (deadlineMs !== undefined && performance.now() >= deadlineMs) {
        throw new DOMException(
          "This browser request expired before it could start.",
          "TimeoutError",
        );
      }
      return run();
    });
  }

  agentMayRead(agentId: string) {
    return this.agentId === null
      ? this.rootAgentId === null || this.rootAgentId === agentId
      : this.agentId === agentId || (this.rootAgentId !== null && this.rootAgentId === agentId);
  }

  agentMayAct(agentId: string) {
    return this.agentMayRead(agentId);
  }

  private assertAgentCanAct(agentId: string) {
    if (!this.agentMayAct(agentId))
      throw new BrowserControlInterrupted({
        message: "This tab belongs to another agent.",
        reason: "agentMismatch",
      });
    if (!this.agentCanActNow(agentId))
      throw new BrowserControlInterrupted({
        message:
          this.isPrivateAgent || this.privateControl
            ? "This tab is under private control."
            : "A human controls this tab.",
        reason: "humanControl",
      });
  }

  async observeAsAgent<A>(agentId: string, run: () => Promise<A>) {
    this.assertOpen();
    if (!this.agentMayRead(agentId))
      throw new BrowserControlInterrupted({
        message: "This tab belongs to another agent.",
        reason: "agentMismatch",
      });
    return this.observe(run);
  }

  async agent<A>(agentId: string, run: () => Promise<A>, deadlineMs?: number) {
    this.assertAgentCanAct(agentId);
    return this.action(
      () => this.agentCanActNow(agentId),
      () => this.observe(run),
      deadlineMs,
    );
  }

  async agentPrivate<A>(agentId: string, run: () => Promise<A>) {
    this.assertOpen();
    this.assertAgentCanAct(agentId);
    this.enterPrivacy();
    // The same agent may use its last snapshot's refs inside the fence.
    this.changeOwner(privateAgent, false);
    return this.enqueue(async () => {
      let completed = false;
      try {
        this.assertOpen();
        await Promise.all(this.handoff);
        this.assertOpen();
        const result = await run();
        completed = true;
        return result;
      } finally {
        if (this.owner === privateAgent) {
          this.privateControl = false;
          // An approved checkout still needs its same-document refs after a private capture.
          this.changeOwner(null, !completed);
        }
      }
    });
  }

  agentCanActNow(agentId: string) {
    return (
      this.agentMayAct(agentId) && this.owner === null && !this.privateControl && !this.humanHold
    );
  }

  async observe<A>(run: () => Promise<A>) {
    this.assertOpen();
    const epoch = this.privacyEpoch;
    const assertPublic = () => {
      if (this.privateControl || epoch !== this.privacyEpoch)
        throw new BrowserControlInterrupted({
          message: "This tab is under private control.",
          reason: "humanControl",
        });
    };
    assertPublic();
    try {
      return await run();
    } finally {
      assertPublic();
    }
  }

  system<A>(run: () => Promise<A>) {
    this.assertOpen();
    return this.enqueue(async () => {
      this.assertOpen();
      return run();
    });
  }

  human<A>(viewerId: string, run: () => Promise<A>) {
    return this.action(() => this.owner === viewerId, run);
  }

  /**
   * Merge into only adjacent waiting work with the same key; the running action and
   * intervening actions keep their order. Work sharing a key must share its input type.
   */
  humanLatest<A>(
    viewerId: string,
    key: string,
    input: A,
    run: (input: A) => Promise<void>,
    merge: (waiting: A, next: A) => A = (_waiting, next) => next,
  ): Promise<void> {
    if (this.signal.aborted || this.owner !== viewerId)
      return this.human(viewerId, () => run(input));
    const latest = this.latestHuman;
    if (latest?.entry.viewerId === viewerId && latest.entry.key === key) {
      latest.entry.input = merge(latest.entry.input as A, input);
      latest.entry.run = run;
      return latest.result;
    }
    const entry = { viewerId, key, input, run };
    const result = this.human(viewerId, async () => {
      if (this.latestHuman?.entry === entry) this.latestHuman = null;
      await entry.run(entry.input);
    });
    this.latestHuman = { entry, result };
    return result;
  }

  private enterPrivacy() {
    this.privacyEpoch++;
    this.privateControl = true;
    this.humanHold = false;
  }

  async take(viewerId: string, privateControl = false) {
    this.assertOpen();
    if (this.owner !== null && this.owner !== viewerId) {
      throw new BrowserControlInterrupted({ message: "Another viewer controls this browser tab." });
    }
    const enteringPrivacy = privateControl && !this.privateControl;
    if (enteringPrivacy) this.enterPrivacy();
    if (this.owner !== viewerId || enteringPrivacy) this.changeOwner(viewerId);
    return this.human(viewerId, async () => {});
  }

  async release(viewerId: string, afterDrain: () => Promise<void> = async () => {}) {
    this.assertOpen();
    if (this.owner !== viewerId) {
      throw new BrowserControlInterrupted({
        message: "Only the controlling viewer can release this browser tab.",
      });
    }
    await this.relinquish(afterDrain, true);
  }

  async disconnect(viewerId: string, afterDrain: () => Promise<void> = async () => {}) {
    if (!this.signal.aborted && this.owner === viewerId) {
      if (this.agentId !== null && !this.privateControl) this.humanHold = true;
      await this.relinquish(afterDrain, false);
    }
  }

  private relinquish(afterDrain: () => Promise<void>, endHold: boolean) {
    this.changeOwner(null);
    const generation = this.epoch;
    return this.enqueue(async () => {
      await Promise.all(this.handoff);
      await afterDrain();
      if (endHold && this.epoch === generation) {
        this.privateControl = false;
        this.humanHold = false;
      }
    });
  }

  async close() {
    if (!this.signal.aborted) {
      this.lifetime.abort();
      this.changeOwner(null);
    }
    await this.tail;
  }
}
