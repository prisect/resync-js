/**
 * Resync client SDK.
 *
 * Local writes are saved with their pending operation in one store write.
 * The outbox is pushed with retries; held writes stay visible locally until a
 * reviewer approves or declines them. Server changes are pulled with a cursor
 * and pending local operations are replayed on top (rebase).
 */

export type JsonObject = Record<string, unknown>;

export type ResyncOperation = 'upsert' | 'update' | 'delete';

export interface SyncRecord {
  collection: string;
  record_id: string;
  scope: string;
  data: JsonObject;
  deleted: boolean;
  seq: number;
}

export interface ClientRecord {
  collection: string;
  recordId: string;
  scope: string;
  data: JsonObject;
  seq: number;
}

export interface ResyncStore {
  load(): Promise<string | null>;
  save(value: string): Promise<void>;
}

export class MemoryStore implements ResyncStore {
  private value: string | null = null;

  async load(): Promise<string | null> {
    return this.value;
  }

  async save(value: string): Promise<void> {
    this.value = value;
  }
}

export class LocalStorageStore implements ResyncStore {
  constructor(private readonly key: string) {}

  async load(): Promise<string | null> {
    if (typeof window === 'undefined' || !window.localStorage) return null;
    return window.localStorage.getItem(this.key);
  }

  async save(value: string): Promise<void> {
    if (typeof window === 'undefined' || !window.localStorage) return;
    window.localStorage.setItem(this.key, value);
  }
}

export interface OutboxOperation {
  op_id: string;
  client_id: string;
  collection: string;
  record_id: string;
  scope: string;
  op: ResyncOperation;
  data: JsonObject;
  schema_version: string;
  created_at: string;
  order: number;
  group_id?: string;
  /** Last server record sequence this write was based on (for reject-if-stale). */
  base_seq?: number;
}

export interface HeldOperation extends OutboxOperation {
  held_id: string;
  reason: string;
  code?: string;
}

export interface RejectedOperation extends OutboxOperation {
  code?: string;
  reason: string;
  at: string;
}

export interface ResyncStatus {
  online: boolean;
  connected: boolean;
  syncing: boolean;
  lastError: string | null;
  pending: number;
  held: number;
  rejected: number;
  cursor: number;
  schemaVersion: string;
  upgradeRequired: boolean;
  clientId: string;
}

export interface ResyncClientOptions {
  projectId: string;
  /** Public project key (`resync_pk_…`). Safe to ship in client code. */
  projectKey: string;
  /** Resync API URL. Defaults to http://localhost:8080. */
  url?: string;
  /** Static user token (`resync_ut_…`). Prefer getToken for short-lived tokens. */
  token?: string;
  /** Async callback that asks your backend for a fresh user token. */
  getToken?: () => string | Promise<string>;
  clientId?: string;
  /** Schema version this app build speaks. Defaults to the server's active schema. */
  schemaVersion?: string;
  store?: ResyncStore;
  fetch?: typeof fetch;
  autoSync?: boolean;
  retryBaseMs?: number;
  retryMaxMs?: number;
  /** Optional background pull interval in ms. 0 disables polling. */
  pollIntervalMs?: number;
  /**
   * Open the live server-sent events channel to wake the SDK up when other
   * devices change data. HTTP push/pull stays the fallback. Defaults to true.
   */
  realtime?: boolean;
  /**
   * Coalesce a burst of live wake-ups into one pull. Defaults to 300 ms.
   */
  wakeupDebounceMs?: number;
}

export type ResyncEvent = 'change' | 'status' | 'held' | 'rejected' | 'decision';

export class ResyncError extends Error {
  status: number;
  code?: string;

  constructor(message: string, status = 0, code?: string) {
    super(message);
    this.name = 'ResyncError';
    this.status = status;
    this.code = code;
  }
}

interface PersistedState {
  version: 1;
  clientId: string;
  cursor: number;
  scopes: string[];
  schemaVersion: string;
  nextOrder: number;
  serverRecords: Record<string, SyncRecord>;
  outbox: OutboxOperation[];
  held: HeldOperation[];
  inbox: RejectedOperation[];
}

interface HelloResponse {
  status: 'ok' | 'upgrade_required' | 'resync_required';
  cursor: number;
  compacted_seq: number;
  server_schema_version: string | null;
  supported_versions: string[];
  protocol_version: number;
  project_id: string;
}

interface PushResult {
  op_id: string;
  client_id: string;
  status: 'accept' | 'hold' | 'reject';
  code?: string;
  reason: string;
  seq?: number;
  held_id?: string;
  record?: SyncRecord;
}

interface PullDecision {
  held_id: string;
  status: string;
  reason: string;
  note: string | null;
  resolved_by: string | null;
  resolved_at: string | null;
  collection: string;
  record_id: string;
  operation: string;
  op_ids: string[];
}

interface PullResponse {
  cursor: number;
  snapshot: boolean;
  resync_required: boolean;
  server_schema_version: string | null;
  scopes: string[];
  remove_scopes: string[];
  removed_records: Array<{ collection: string; record_id: string }>;
  records: SyncRecord[];
  decisions: PullDecision[];
}

const PROTOCOL_VERSION = 1;
const PUSH_BATCH = 200;

function keyOf(collection: string, recordId: string): string {
  return `${collection}\u0000${recordId}`;
}

function randomId(): string {
  const cryptoApi = (globalThis as { crypto?: { randomUUID?: () => string } }).crypto;
  if (cryptoApi?.randomUUID) return cryptoApi.randomUUID();
  return `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
}

function cloneData(data: JsonObject): JsonObject {
  return JSON.parse(JSON.stringify(data)) as JsonObject;
}

function wildcardMatch(pattern: string, text: string): boolean {
  const p = [...pattern];
  const t = [...text];
  let pi = 0;
  let ti = 0;
  let star = -1;
  let mark = 0;
  while (ti < t.length) {
    if (pi < p.length && (p[pi] === t[ti] || p[pi] === '?')) {
      pi += 1;
      ti += 1;
    } else if (pi < p.length && p[pi] === '*') {
      star = pi;
      pi += 1;
      mark = ti;
    } else if (star >= 0) {
      pi = star + 1;
      mark += 1;
      ti = mark;
    } else {
      return false;
    }
  }
  while (pi < p.length && p[pi] === '*') pi += 1;
  return pi === p.length;
}

function looksLikeNetworkError(error: unknown): boolean {
  if (error instanceof ResyncError) return error.status === 0 || error.status >= 500 || error.status === 429;
  return true;
}

export class ResyncClient {
  readonly projectId: string;
  readonly projectKey: string;

  private readonly url: string;
  private readonly store: ResyncStore;
  private readonly fetchImpl: typeof fetch;
  private readonly getTokenFn?: () => string | Promise<string>;
  private readonly staticToken?: string;
  private readonly autoSync: boolean;
  private readonly retryBaseMs: number;
  private readonly retryMaxMs: number;
  private readonly pollIntervalMs: number;
  private readonly explicitSchemaVersion: boolean;
  private readonly realtimeEnabled: boolean;
  private readonly wakeupDebounceMs: number;

  private state: PersistedState;
  private loaded = false;
  private loadPromise: Promise<void> | null = null;
  private saveChain: Promise<void> = Promise.resolve();

  private onlineFlag: boolean;
  private connectedFlag = false;
  private syncingFlag = false;
  private upgradeRequiredFlag = false;
  private lastErrorFlag: string | null = null;
  private closed = false;
  private syncPromise: Promise<void> | null = null;
  private retryTimer: ReturnType<typeof setTimeout> | null = null;
  private retryAttempt = 0;
  private pollTimer: ReturnType<typeof setInterval> | null = null;
  private queueTimer: ReturnType<typeof setTimeout> | null = null;
  private streamAbort: AbortController | null = null;
  private streamRetryTimer: ReturnType<typeof setTimeout> | null = null;
  private streamDisabled = false;
  private wakeupTimer: ReturnType<typeof setTimeout> | null = null;
  private readonly querySubscriptions = new Set<{
    collection: string;
    filter?: (record: ClientRecord) => boolean;
    listener: (records: ClientRecord[]) => void;
    last: string;
  }>();
  private browserListenersBound = false;
  private readonly onBrowserOnline = () => this.setOnline(true);
  private readonly onBrowserOffline = () => this.setOnline(false);
  private readonly listeners = new Map<ResyncEvent, Set<(payload?: unknown) => void>>();

  constructor(options: ResyncClientOptions) {
    if (!options.projectId || !options.projectKey) {
      throw new ResyncError('projectId and projectKey are required.', 0, 'invalid_options');
    }
    if (!options.token && !options.getToken) {
      throw new ResyncError('Provide token or getToken in ResyncClient options.', 0, 'invalid_options');
    }
    this.projectId = options.projectId;
    this.projectKey = options.projectKey;
    this.url = (options.url ?? 'http://localhost:8080').replace(/\/+$/, '');
    this.store =
      options.store ??
      (typeof window !== 'undefined' && window.localStorage
        ? new LocalStorageStore(`resync:${options.projectId}`)
        : new MemoryStore());
    this.fetchImpl = options.fetch ?? ((...args) => fetch(...args));
    this.getTokenFn = options.getToken;
    this.staticToken = options.token;
    this.autoSync = options.autoSync ?? true;
    this.retryBaseMs = options.retryBaseMs ?? 500;
    this.retryMaxMs = options.retryMaxMs ?? 30_000;
    this.pollIntervalMs = options.pollIntervalMs ?? 0;
    this.explicitSchemaVersion = options.schemaVersion !== undefined;
    this.realtimeEnabled = options.realtime ?? true;
    this.wakeupDebounceMs = options.wakeupDebounceMs ?? 300;
    this.onlineFlag =
      typeof navigator !== 'undefined' && typeof navigator.onLine === 'boolean'
        ? navigator.onLine
        : true;
    this.state = {
      version: 1,
      clientId: options.clientId ?? randomId(),
      cursor: 0,
      scopes: [],
      schemaVersion: options.schemaVersion ?? '',
      nextOrder: 1,
      serverRecords: {},
      outbox: [],
      held: [],
      inbox: [],
    };
  }

  // ---------- lifecycle ----------

  async connect(): Promise<void> {
    await this.ensureLoaded();
    this.bindBrowserListeners();
    if (!this.onlineFlag) {
      this.emit('status');
      return;
    }
    try {
      await this.handshake();
      if (this.connectedFlag) await this.sync();
    } catch (error) {
      this.handleSyncError(error);
    }
    if (this.pollIntervalMs > 0) this.startPolling();
    if (this.connectedFlag) this.startEventStream();
  }

  close(): void {
    this.closed = true;
    this.unbindBrowserListeners();
    if (this.retryTimer) clearTimeout(this.retryTimer);
    if (this.queueTimer) clearTimeout(this.queueTimer);
    if (this.pollTimer) clearInterval(this.pollTimer);
    if (this.streamRetryTimer) clearTimeout(this.streamRetryTimer);
    if (this.wakeupTimer) clearTimeout(this.wakeupTimer);
    this.retryTimer = null;
    this.queueTimer = null;
    this.pollTimer = null;
    this.streamRetryTimer = null;
    this.wakeupTimer = null;
    this.stopEventStream();
  }

  setOnline(online: boolean): void {
    if (this.onlineFlag === online) return;
    this.onlineFlag = online;
    this.emit('status');
    if (online && !this.closed) {
      this.retryAttempt = 0;
      this.queueSync(0);
      if (this.connectedFlag) this.startEventStream();
    } else if (!online) {
      this.stopEventStream();
    }
  }

  /**
   * Local migrator hook: move pending operations to a new schema version.
   * Pass a migrate function to change op data to the new shape when needed.
   */
  setSchemaVersion(version: string, migrate?: (op: OutboxOperation) => JsonObject): void {
    const rewrite = (op: OutboxOperation) => {
      if (op.schema_version === version) return;
      op.schema_version = version;
      if (migrate && op.op !== 'delete') {
        op.data = cloneData(migrate({ ...op, data: cloneData(op.data) }));
      }
    };
    for (const op of this.state.outbox) rewrite(op);
    for (const op of this.state.held) rewrite(op);
    this.state.schemaVersion = version;
    this.upgradeRequiredFlag = false;
    this.lastErrorFlag = null;
    void this.persist().catch(() => {});
    this.queueSync(0);
    this.emit('status');
  }

  async sync(): Promise<void> {
    await this.ensureLoaded();
    if (this.closed || !this.onlineFlag) {
      this.emit('status');
      return;
    }
    if (this.syncPromise) return this.syncPromise;
    const task = this.runSync();
    this.syncPromise = task;
    try {
      await task;
    } finally {
      this.syncPromise = null;
    }
  }

  // ---------- local API ----------

  async insert(
    collection: string,
    recordId: string,
    data: JsonObject,
    options: { scope?: string } = {},
  ): Promise<string> {
    return this.enqueue('upsert', collection, recordId, data, options.scope);
  }

  async update(
    collection: string,
    recordId: string,
    patch: JsonObject,
    options: { scope?: string } = {},
  ): Promise<string> {
    return this.enqueue('update', collection, recordId, patch, options.scope);
  }

  async delete(
    collection: string,
    recordId: string,
    options: { scope?: string } = {},
  ): Promise<string> {
    return this.enqueue('delete', collection, recordId, {}, options.scope);
  }

  /**
   * Queue several operations as one atomic group. The server accepts, holds
   * or rejects the whole group together.
   */
  async batch(
    operations: Array<{
      op: ResyncOperation;
      collection: string;
      recordId: string;
      data?: JsonObject;
      scope?: string;
    }>,
  ): Promise<string[]> {
    await this.ensureLoaded();
    if (operations.length === 0) return [];
    if (operations.length > PUSH_BATCH) {
      throw new ResyncError(
        `A batch can hold at most ${PUSH_BATCH} operations. Split it into smaller batches.`,
        0,
        'batch_too_large',
      );
    }
    const groupId = randomId();
    const currentRecords = this.materialize();
    const ids: string[] = [];
    for (const item of operations) {
      if (!item.collection || !item.recordId) {
        throw new ResyncError('collection and recordId are required.', 0, 'invalid_operation');
      }
      const data = item.data ?? {};
      if (item.op !== 'delete' && (typeof data !== 'object' || data === null || Array.isArray(data))) {
        throw new ResyncError('data must be a JSON object.', 0, 'invalid_operation');
      }
      const current = currentRecords.get(keyOf(item.collection, item.recordId));
      const outboxOp: OutboxOperation = {
        op_id: randomId(),
        client_id: this.state.clientId,
        collection: item.collection,
        record_id: item.recordId,
        scope: item.scope?.trim() || current?.scope || 'team:default',
        op: item.op,
        data: item.op === 'delete' ? {} : cloneData(data),
        schema_version: this.state.schemaVersion || 'v1',
        created_at: new Date().toISOString(),
        order: this.state.nextOrder++,
        group_id: groupId,
        ...(current && current.seq > 0 ? { base_seq: current.seq } : {}),
      };
      this.state.outbox.push(outboxOp);
      ids.push(outboxOp.op_id);
    }
    await this.persist();
    this.emit('change');
    this.emit('status');
    this.queueSync(0);
    return ids;
  }

  get(collection: string, recordId: string): JsonObject | null {
    const record = this.materialize().get(keyOf(collection, recordId));
    return record ? cloneData(record.data) : null;
  }

  list(collection: string): ClientRecord[] {
    const records: ClientRecord[] = [];
    for (const record of this.materialize().values()) {
      if (record.collection === collection) {
        records.push({
          collection: record.collection,
          recordId: record.recordId,
          scope: record.scope,
          data: cloneData(record.data),
          seq: record.seq,
        });
      }
    }
    return records.sort((a, b) => a.recordId.localeCompare(b.recordId));
  }

  /** Return records for one collection, optionally filtered. */
  query(collection: string, filter?: (record: ClientRecord) => boolean): ClientRecord[] {
    return this.list(collection).filter((record) => (filter ? filter(record) : true));
  }

  /**
   * Subscribe to the result of a query. The listener is called once with the
   * current result and again after every local write, push, pull or decision
   * that changes the result.
   */
  watchQuery(
    collection: string,
    listener: (records: ClientRecord[]) => void,
    options: { filter?: (record: ClientRecord) => boolean } = {},
  ): () => void {
    const subscription = {
      collection,
      filter: options.filter,
      listener,
      last: '',
    };
    const initial = this.runQuery(subscription);
    subscription.last = JSON.stringify(initial);
    this.querySubscriptions.add(subscription);
    try {
      listener(initial);
    } catch {
      // Listener errors must not break sync.
    }
    return () => {
      this.querySubscriptions.delete(subscription);
    };
  }

  heldWrites(): HeldOperation[] {
    return this.state.held.map((item) => ({ ...item, data: cloneData(item.data) }));
  }

  rejectedWrites(): RejectedOperation[] {
    return this.state.inbox.map((item) => ({ ...item, data: cloneData(item.data) }));
  }

  async discardRejected(opId: string): Promise<void> {
    await this.ensureLoaded();
    const before = this.state.inbox.length;
    this.state.inbox = this.state.inbox.filter((item) => item.op_id !== opId);
    if (this.state.inbox.length !== before) {
      await this.persist();
      this.emit('rejected');
      this.emit('change');
    }
  }

  async retryRejected(opId: string): Promise<void> {
    await this.ensureLoaded();
    const found = this.state.inbox.find((item) => item.op_id === opId);
    if (!found) return;
    this.state.inbox = this.state.inbox.filter((item) => item.op_id !== opId);
    // A user retry is a new attempt: give it a new op id and rebase it on the
    // latest server record sequence the device has.
    const current = this.materialize().get(keyOf(found.collection, found.record_id));
    const retried: OutboxOperation = {
      op_id: randomId(),
      client_id: found.client_id,
      collection: found.collection,
      record_id: found.record_id,
      scope: found.scope,
      op: found.op,
      data: found.data,
      schema_version: found.schema_version,
      created_at: found.created_at,
      order: this.state.nextOrder++,
      ...(current && current.seq > 0 ? { base_seq: current.seq } : {}),
    };
    this.state.outbox.push(retried);
    await this.persist();
    this.emit('change');
    this.emit('status');
    this.queueSync(0);
  }

  status(): ResyncStatus {
    return {
      online: this.onlineFlag,
      connected: this.connectedFlag,
      syncing: this.syncingFlag,
      lastError: this.lastErrorFlag,
      pending: this.state.outbox.length,
      held: this.state.held.length,
      rejected: this.state.inbox.length,
      cursor: this.state.cursor,
      schemaVersion: this.state.schemaVersion,
      upgradeRequired: this.upgradeRequiredFlag,
      clientId: this.state.clientId,
    };
  }

  subscribe(listener: () => void): () => void {
    return this.on('change', listener);
  }

  on(event: ResyncEvent, listener: (payload?: unknown) => void): () => void {
    let set = this.listeners.get(event);
    if (!set) {
      set = new Set();
      this.listeners.set(event, set);
    }
    set.add(listener);
    return () => {
      set?.delete(listener);
    };
  }

  // ---------- internals ----------

  private emit(event: ResyncEvent, payload?: unknown): void {
    const set = this.listeners.get(event);
    if (set) {
      for (const listener of set) {
        try {
          listener(payload);
        } catch {
          // Listener errors must not break sync.
        }
      }
    }
    if (event === 'change') this.refreshQuerySubscriptions();
  }

  private emitChange(): void {
    this.emit('change');
    this.emit('status');
  }

  private runQuery(subscription: {
    collection: string;
    filter?: (record: ClientRecord) => boolean;
  }): ClientRecord[] {
    return this.list(subscription.collection).filter((record) =>
      subscription.filter ? subscription.filter(record) : true,
    );
  }

  private refreshQuerySubscriptions(): void {
    if (this.querySubscriptions.size === 0) return;
    for (const subscription of this.querySubscriptions) {
      let result: ClientRecord[];
      try {
        result = this.runQuery(subscription);
      } catch {
        continue;
      }
      const text = JSON.stringify(result);
      if (text === subscription.last) continue;
      subscription.last = text;
      try {
        subscription.listener(result);
      } catch {
        // Listener errors must not break sync.
      }
    }
  }

  private startEventStream(): void {
    if (
      !this.realtimeEnabled ||
      !this.autoSync ||
      this.closed ||
      this.streamDisabled ||
      this.streamAbort ||
      !this.onlineFlag
    ) {
      return;
    }
    const controller = new AbortController();
    this.streamAbort = controller;
    void (async () => {
      let retry = true;
      try {
        // Mint a short-lived single-use ticket with the authenticated POST and
        // put only the ticket in the stream URL. The user token never lands in
        // URL logs, proxy logs or browser history.
        let ticket: string;
        try {
          const minted = await this.request<{ ticket: string }>
            ('/api/v1/sync/events/ticket', { client_id: this.state.clientId });
          ticket = minted.ticket;
        } catch (error) {
          if (error instanceof ResyncError && (error.status === 403 || error.status === 404)) {
            this.streamDisabled = true;
            retry = false;
            return;
          }
          throw error;
        }
        const response = await this.fetchImpl(
          `${this.url}/api/v1/sync/events?client_id=${encodeURIComponent(this.state.clientId)}&ticket=${encodeURIComponent(ticket)}`,
          {
            method: 'GET',
            headers: {
              Accept: 'text/event-stream',
              'X-Resync-Project-Id': this.projectId,
            },
            signal: controller.signal,
          },
        );
        if (response.status === 403 || response.status === 404) {
          this.streamDisabled = true;
          retry = false;
          return;
        }
        if (!response.ok || !response.body) return;
        // The stream is open now. Pull once to catch changes that landed while
        // the previous stream was down or this one was opening.
        this.scheduleWakeup();
        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        let buffer = '';
        while (!controller.signal.aborted) {
          const { value, done } = await reader.read();
          if (done) break;
          buffer += decoder.decode(value, { stream: true });
          let boundary = buffer.indexOf('\n\n');
          while (boundary >= 0) {
            const block = buffer.slice(0, boundary);
            buffer = buffer.slice(boundary + 2);
            let eventName = 'message';
            const dataLines: string[] = [];
            for (const line of block.split(/\r?\n/)) {
              if (line.startsWith('event:')) eventName = line.slice(6).trim();
              else if (line.startsWith('data:')) dataLines.push(line.slice(5).trim());
            }
            if (dataLines.length > 0) {
              const data = dataLines.join('\n');
              if (eventName === 'sync' || data.includes('"type":"sync"')) {
                this.scheduleWakeup();
              }
            }
            boundary = buffer.indexOf('\n\n');
          }
        }
      } catch {
        // No stream: polling and the next sync still work over HTTP.
      } finally {
        if (this.streamAbort === controller) this.streamAbort = null;
        if (retry && !this.closed && !this.streamDisabled && this.onlineFlag) {
          this.scheduleStreamRetry();
        }
      }
    })();
  }

  private stopEventStream(): void {
    if (this.streamAbort) {
      this.streamAbort.abort();
      this.streamAbort = null;
    }
    if (this.streamRetryTimer) {
      clearTimeout(this.streamRetryTimer);
      this.streamRetryTimer = null;
    }
    if (this.wakeupTimer) {
      clearTimeout(this.wakeupTimer);
      this.wakeupTimer = null;
    }
  }

  /// Coalesce a burst of wake-up events into one pull.
  private scheduleWakeup(): void {
    if (this.closed || !this.onlineFlag) return;
    if (this.wakeupTimer) return;
    this.wakeupTimer = setTimeout(() => {
      this.wakeupTimer = null;
      if (!this.closed && this.onlineFlag) this.sync().catch(() => {});
    }, this.wakeupDebounceMs);
    const maybeTimer = this.wakeupTimer as unknown as { unref?: () => void };
    maybeTimer.unref?.();
  }

  private scheduleStreamRetry(): void {
    if (this.streamRetryTimer || this.closed || this.streamDisabled) return;
    this.streamRetryTimer = setTimeout(() => {
      this.streamRetryTimer = null;
      if (!this.closed && this.onlineFlag && this.connectedFlag) this.startEventStream();
    }, 2000);
    const maybeTimer = this.streamRetryTimer as unknown as { unref?: () => void };
    maybeTimer.unref?.();
  }

  private async ensureLoaded(): Promise<void> {
    if (this.loaded) return;
    if (this.loadPromise) return this.loadPromise;
    this.loadPromise = (async () => {
      const raw = await this.store.load();
      if (raw) {
        try {
          const parsed = JSON.parse(raw) as Partial<PersistedState>;
          this.state = {
            version: 1,
            clientId:
              typeof parsed.clientId === 'string' && parsed.clientId
                ? parsed.clientId
                : this.state.clientId,
            cursor: typeof parsed.cursor === 'number' && parsed.cursor >= 0 ? parsed.cursor : 0,
            scopes: Array.isArray(parsed.scopes)
              ? parsed.scopes.filter((item): item is string => typeof item === 'string')
              : [],
            schemaVersion:
              this.explicitSchemaVersion
                ? this.state.schemaVersion
                : typeof parsed.schemaVersion === 'string'
                  ? parsed.schemaVersion
                  : this.state.schemaVersion,
            nextOrder:
              typeof parsed.nextOrder === 'number'
                ? parsed.nextOrder
                : (parsed.outbox?.length ?? 0) + (parsed.held?.length ?? 0) + 1,
            serverRecords:
              parsed.serverRecords && typeof parsed.serverRecords === 'object'
                ? parsed.serverRecords
                : {},
            outbox: Array.isArray(parsed.outbox) ? parsed.outbox : [],
            held: Array.isArray(parsed.held) ? parsed.held : [],
            inbox: Array.isArray(parsed.inbox) ? parsed.inbox : [],
          };
        } catch {
          // Corrupt local data: keep the generated state instead of crashing.
        }
      }
      this.loaded = true;
      this.emit('status');
    })();
    try {
      await this.loadPromise;
    } finally {
      this.loadPromise = null;
    }
  }

  private persist(): Promise<void> {
    const snapshot = JSON.stringify(this.state);
    this.saveChain = this.saveChain
      .catch(() => {})
      .then(() => this.store.save(snapshot));
    return this.saveChain;
  }

  private bindBrowserListeners(): void {
    if (this.browserListenersBound || typeof window === 'undefined') return;
    window.addEventListener('online', this.onBrowserOnline);
    window.addEventListener('offline', this.onBrowserOffline);
    this.browserListenersBound = true;
  }

  private unbindBrowserListeners(): void {
    if (!this.browserListenersBound || typeof window === 'undefined') return;
    window.removeEventListener('online', this.onBrowserOnline);
    window.removeEventListener('offline', this.onBrowserOffline);
    this.browserListenersBound = false;
  }

  private startPolling(): void {
    if (this.pollTimer) return;
    this.pollTimer = setInterval(() => {
      if (this.onlineFlag && !this.closed) {
        this.sync().catch(() => {});
      }
    }, this.pollIntervalMs);
    const maybeTimer = this.pollTimer as unknown as { unref?: () => void };
    maybeTimer.unref?.();
  }

  private async token(): Promise<string> {
    const value = this.getTokenFn ? await this.getTokenFn() : this.staticToken;
    if (!value) throw new ResyncError('No user token available.', 401, 'auth');
    return value;
  }

  private async request<T>(path: string, body: unknown): Promise<T> {
    const token = await this.token();
    let response: Response;
    try {
      response = await this.fetchImpl(`${this.url}${path}`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${token}`,
          'X-Resync-Project-Id': this.projectId,
        },
        body: JSON.stringify(body),
      });
    } catch {
      throw new ResyncError('Could not reach the Resync server.', 0, 'network');
    }
    const data = (await response.json().catch(() => ({}))) as Record<string, unknown>;
    if (!response.ok) {
      const message =
        typeof data.error === 'string' ? data.error : `Request failed (${response.status})`;
      throw new ResyncError(message, response.status, 'http');
    }
    return data as T;
  }

  private async handshake(): Promise<boolean> {
    const result = await this.request<HelloResponse>('/api/v1/sync/hello', {
      client_id: this.state.clientId,
      cursor: this.state.cursor,
      schema_version: this.state.schemaVersion || undefined,
      protocol_version: PROTOCOL_VERSION,
      pending_ops: this.state.outbox.length + this.state.held.length,
    });
    if (result.project_id && result.project_id !== this.projectId) {
      throw new ResyncError(
        'This user token belongs to a different project.',
        403,
        'project_mismatch',
      );
    }
    if (!this.explicitSchemaVersion && result.server_schema_version) {
      this.state.schemaVersion = result.server_schema_version;
    }
    if (!this.state.schemaVersion) this.state.schemaVersion = 'v1';
    if (result.status === 'upgrade_required') {
      this.upgradeRequiredFlag = true;
      this.connectedFlag = false;
      this.lastErrorFlag = 'upgrade_required';
      await this.persist();
      this.emitChange();
      return false;
    }
    if (result.status === 'resync_required') {
      this.state.cursor = 0;
      this.state.serverRecords = {};
    }
    this.upgradeRequiredFlag = false;
    this.connectedFlag = true;
    await this.persist();
    this.emit('status');
    return true;
  }

  private async runSync(): Promise<void> {
    this.syncingFlag = true;
    this.emit('status');
    try {
      if (!this.connectedFlag || this.upgradeRequiredFlag) {
        const ready = await this.handshake();
        if (!ready) return;
      }
      await this.pushOutbox();
      await this.pullChanges();
      this.retryAttempt = 0;
      this.lastErrorFlag = null;
      this.connectedFlag = true;
      this.startEventStream();
    } catch (error) {
      this.handleSyncError(error);
      throw error;
    } finally {
      this.syncingFlag = false;
      await this.persist().catch(() => {});
      this.emitChange();
    }
  }

  private handleSyncError(error: unknown): void {
    const message = error instanceof Error ? error.message : 'Sync failed.';
    this.lastErrorFlag = message;
    if (error instanceof ResyncError && error.code === 'project_mismatch') {
      this.connectedFlag = false;
    }
    this.emit('status');
    if (!this.closed && this.autoSync && looksLikeNetworkError(error)) {
      this.scheduleRetry();
    }
  }

  private scheduleRetry(): void {
    if (this.closed || !this.autoSync) return;
    if (this.retryTimer) clearTimeout(this.retryTimer);
    const delay = Math.min(
      this.retryMaxMs,
      this.retryBaseMs * 2 ** Math.min(this.retryAttempt, 10),
    );
    this.retryAttempt += 1;
    this.retryTimer = setTimeout(() => {
      this.retryTimer = null;
      if (!this.closed && this.onlineFlag) {
        this.sync().catch(() => {});
      }
    }, delay);
    const maybeTimer = this.retryTimer as unknown as { unref?: () => void };
    maybeTimer.unref?.();
  }

  private queueSync(delay: number): void {
    if (this.closed || !this.autoSync || !this.onlineFlag) return;
    if (this.queueTimer) return;
    this.queueTimer = setTimeout(() => {
      this.queueTimer = null;
      if (!this.closed && this.onlineFlag) {
        this.sync().catch(() => {});
      }
    }, delay);
    const maybeTimer = this.queueTimer as unknown as { unref?: () => void };
    maybeTimer.unref?.();
  }

  private async enqueue(
    op: ResyncOperation,
    collection: string,
    recordId: string,
    data: JsonObject,
    scope?: string,
  ): Promise<string> {
    await this.ensureLoaded();
    if (!collection || !recordId) {
      throw new ResyncError('collection and recordId are required.', 0, 'invalid_operation');
    }
    if (op !== 'delete' && (typeof data !== 'object' || data === null || Array.isArray(data))) {
      throw new ResyncError('data must be a JSON object.', 0, 'invalid_operation');
    }
    const current = this.materialize().get(keyOf(collection, recordId));
    const effectiveScope = scope?.trim() || current?.scope || 'team:default';
    const outboxOp: OutboxOperation = {
      op_id: randomId(),
      client_id: this.state.clientId,
      collection,
      record_id: recordId,
      scope: effectiveScope,
      op,
      data: op === 'delete' ? {} : cloneData(data),
      schema_version: this.state.schemaVersion || 'v1',
      created_at: new Date().toISOString(),
      order: this.state.nextOrder++,
      ...(current && current.seq > 0 ? { base_seq: current.seq } : {}),
    };
    this.state.outbox.push(outboxOp);
    await this.persist();
    this.emit('change');
    this.emit('status');
    this.queueSync(0);
    return outboxOp.op_id;
  }

  private fmtOp(op: OutboxOperation) {
    return {
      op_id: op.op_id,
      collection: op.collection,
      record_id: op.record_id,
      scope: op.scope,
      op: op.op,
      data: op.data,
      schema_version: op.schema_version,
      ...(op.group_id ? { group_id: op.group_id } : {}),
      ...(op.base_seq !== undefined ? { base_seq: op.base_seq } : {}),
    };
  }

  /**
   * Take the next push batch. A group is never split across push requests:
   * groups are added whole until the batch reaches PUSH_BATCH. A unit larger
   * than PUSH_BATCH (only possible from an older persisted outbox) is sent
   * alone so it stays atomic.
   */
  private nextPushBatch(): OutboxOperation[] {
    const batch: OutboxOperation[] = [];
    let index = 0;
    while (index < this.state.outbox.length) {
      const groupId = this.state.outbox[index].group_id;
      let end = index + 1;
      if (groupId) {
        while (end < this.state.outbox.length && this.state.outbox[end].group_id === groupId) {
          end += 1;
        }
      }
      const unitSize = end - index;
      if (batch.length > 0 && batch.length + unitSize > PUSH_BATCH) break;
      for (let cursor = index; cursor < end; cursor += 1) {
        batch.push(this.state.outbox[cursor]);
      }
      index = end;
    }
    return batch;
  }

  private async pushOutbox(): Promise<void> {
    if (this.state.outbox.length === 0) return;
    let rounds = 0;
    while (this.state.outbox.length > 0 && rounds < 20) {
      rounds += 1;
      if (this.upgradeRequiredFlag) return;
      const batch = this.nextPushBatch();
      const batchIds = new Set(batch.map((item) => item.op_id));
      const response = await this.request<{ results: PushResult[] }>('/api/v1/sync/push', {
        client_id: this.state.clientId,
        schema_version: this.state.schemaVersion || undefined,
        pending_ops: this.state.outbox.length + this.state.held.length,
        ops: batch.map((item) => this.fmtOp(item)),
      });
      const byOp = new Map(response.results.map((item) => [item.op_id, item]));
      let progressed = false;
      let hitUpgrade = false;
      for (const op of batch) {
        const result = byOp.get(op.op_id);
        if (!result) continue;
        if (result.status === 'accept') {
          this.removeFromOutbox(op.op_id);
          if (result.record) this.applyServerRecord(result.record);
          progressed = true;
        } else if (result.status === 'hold') {
          this.removeFromOutbox(op.op_id);
          if (!this.state.held.some((item) => item.op_id === op.op_id)) {
            this.state.held.push({
              ...op,
              held_id: result.held_id ?? '',
              reason: result.reason,
              code: result.code,
            });
          }
          progressed = true;
          this.emit('held', { op_id: op.op_id, held_id: result.held_id, reason: result.reason });
        } else {
          if (result.code === 'upgrade_required') {
            hitUpgrade = true;
            this.upgradeRequiredFlag = true;
            this.lastErrorFlag = 'upgrade_required';
            this.emit('status');
            break;
          }
          this.removeFromOutbox(op.op_id);
          this.state.inbox.push({
            ...op,
            code: result.code,
            reason: result.reason,
            at: new Date().toISOString(),
          });
          progressed = true;
          this.emit('rejected', { op_id: op.op_id, code: result.code, reason: result.reason });
        }
      }
      await this.persist();
      if (hitUpgrade) return;
      // Drop any ops no longer present; if the server skipped an op, keep it.
      for (const id of batchIds) {
        // No-op: kept ops remain in outbox for retry.
        void id;
      }
      if (!progressed) return;
    }
  }

  private removeFromOutbox(opId: string): void {
    this.state.outbox = this.state.outbox.filter((item) => item.op_id !== opId);
  }

  private applyServerRecord(record: SyncRecord): void {
    const key = keyOf(record.collection, record.record_id);
    if (record.deleted) {
      delete this.state.serverRecords[key];
    } else {
      this.state.serverRecords[key] = {
        collection: record.collection,
        record_id: record.record_id,
        scope: record.scope,
        data: record.data,
        deleted: false,
        seq: record.seq,
      };
    }
  }

  private async pullChanges(): Promise<void> {
    const response = await this.request<PullResponse>('/api/v1/sync/pull', {
      client_id: this.state.clientId,
      cursor: this.state.cursor,
      schema_version: this.state.schemaVersion || undefined,
      pending_ops: this.state.outbox.length + this.state.held.length,
    });
    if (response.snapshot) {
      this.state.serverRecords = {};
    } else {
      const readableScopes = Array.isArray(response.scopes) ? response.scopes : [];
      for (const pattern of response.remove_scopes ?? []) {
        for (const [key, record] of Object.entries(this.state.serverRecords)) {
          if (!wildcardMatch(pattern, record.scope)) continue;
          // Keep records that are still readable under a new scope pattern.
          if (readableScopes.some((next) => wildcardMatch(next, record.scope))) continue;
          delete this.state.serverRecords[key];
        }
      }
      for (const removal of response.removed_records ?? []) {
        delete this.state.serverRecords[keyOf(removal.collection, removal.record_id)];
      }
    }
    for (const record of response.records ?? []) {
      this.applyServerRecord(record);
    }
    if (!this.explicitSchemaVersion && response.server_schema_version) {
      this.state.schemaVersion = response.server_schema_version;
    }
    this.state.cursor = response.cursor;
    if (Array.isArray(response.scopes)) this.state.scopes = response.scopes;
    for (const decision of response.decisions ?? []) {
      this.applyDecision(decision);
    }
    await this.persist();
  }

  private applyDecision(decision: PullDecision): void {
    for (const opId of decision.op_ids ?? []) {
      const held = this.state.held.find((item) => item.op_id === opId);
      if (!held) continue;
      this.state.held = this.state.held.filter((item) => item.op_id !== opId);
      if (decision.status === 'rejected') {
        this.state.inbox.push({
          op_id: held.op_id,
          client_id: held.client_id,
          collection: held.collection,
          record_id: held.record_id,
          scope: held.scope,
          op: held.op,
          data: held.data,
          schema_version: held.schema_version,
          created_at: held.created_at,
          order: held.order,
          ...(held.group_id ? { group_id: held.group_id } : {}),
          ...(held.base_seq !== undefined ? { base_seq: held.base_seq } : {}),
          code: 'rejected_by_reviewer',
          reason: decision.note ?? 'Held write was declined.',
          at: decision.resolved_at ?? new Date().toISOString(),
        });
        this.emit('rejected', {
          op_id: held.op_id,
          code: 'rejected_by_reviewer',
          reason: decision.note ?? 'Held write was declined.',
        });
      }
      this.emit('decision', { op_id: opId, status: decision.status });
    }
  }

  private materialize(): Map<string, ClientRecord> {
    const map = new Map<string, ClientRecord>();
    for (const record of Object.values(this.state.serverRecords)) {
      if (record.deleted) continue;
      map.set(keyOf(record.collection, record.record_id), {
        collection: record.collection,
        recordId: record.record_id,
        scope: record.scope,
        data: cloneData(record.data),
        seq: record.seq ?? 0,
      });
    }
    const pending = [...this.state.outbox, ...this.state.held].sort(
      (a, b) => (a.order ?? 0) - (b.order ?? 0),
    );
    for (const op of pending) {
      const key = keyOf(op.collection, op.record_id);
      if (op.op === 'delete') {
        map.delete(key);
      } else if (op.op === 'upsert') {
        const previous = map.get(key);
        map.set(key, {
          collection: op.collection,
          recordId: op.record_id,
          scope: op.scope,
          data: cloneData(op.data),
          seq: previous?.seq ?? 0,
        });
      } else {
        const previous = map.get(key);
        map.set(key, {
          collection: op.collection,
          recordId: op.record_id,
          scope: op.scope || previous?.scope || 'team:default',
          data: { ...(previous?.data ?? {}), ...cloneData(op.data) },
          seq: previous?.seq ?? 0,
        });
      }
    }
    return map;
  }
}

export default ResyncClient;
