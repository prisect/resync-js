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
export declare class MemoryStore implements ResyncStore {
    private value;
    load(): Promise<string | null>;
    save(value: string): Promise<void>;
}
export declare class LocalStorageStore implements ResyncStore {
    private readonly key;
    constructor(key: string);
    load(): Promise<string | null>;
    save(value: string): Promise<void>;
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
export declare class ResyncError extends Error {
    status: number;
    code?: string;
    constructor(message: string, status?: number, code?: string);
}
export declare class ResyncClient {
    readonly projectId: string;
    readonly projectKey: string;
    private readonly url;
    private readonly store;
    private readonly fetchImpl;
    private readonly getTokenFn?;
    private readonly staticToken?;
    private readonly autoSync;
    private readonly retryBaseMs;
    private readonly retryMaxMs;
    private readonly pollIntervalMs;
    private readonly explicitSchemaVersion;
    private readonly realtimeEnabled;
    private readonly wakeupDebounceMs;
    private state;
    private loaded;
    private loadPromise;
    private saveChain;
    private onlineFlag;
    private connectedFlag;
    private syncingFlag;
    private upgradeRequiredFlag;
    private lastErrorFlag;
    private closed;
    private syncPromise;
    private retryTimer;
    private retryAttempt;
    private pollTimer;
    private queueTimer;
    private streamAbort;
    private streamRetryTimer;
    private streamDisabled;
    private wakeupTimer;
    private readonly querySubscriptions;
    private browserListenersBound;
    private readonly onBrowserOnline;
    private readonly onBrowserOffline;
    private readonly listeners;
    constructor(options: ResyncClientOptions);
    connect(): Promise<void>;
    close(): void;
    setOnline(online: boolean): void;
    /**
     * Local migrator hook: move pending operations to a new schema version.
     * Pass a migrate function to change op data to the new shape when needed.
     */
    setSchemaVersion(version: string, migrate?: (op: OutboxOperation) => JsonObject): void;
    sync(): Promise<void>;
    insert(collection: string, recordId: string, data: JsonObject, options?: {
        scope?: string;
    }): Promise<string>;
    update(collection: string, recordId: string, patch: JsonObject, options?: {
        scope?: string;
    }): Promise<string>;
    delete(collection: string, recordId: string, options?: {
        scope?: string;
    }): Promise<string>;
    /**
     * Queue several operations as one atomic group. The server accepts, holds
     * or rejects the whole group together.
     */
    batch(operations: Array<{
        op: ResyncOperation;
        collection: string;
        recordId: string;
        data?: JsonObject;
        scope?: string;
    }>): Promise<string[]>;
    get(collection: string, recordId: string): JsonObject | null;
    list(collection: string): ClientRecord[];
    /** Return records for one collection, optionally filtered. */
    query(collection: string, filter?: (record: ClientRecord) => boolean): ClientRecord[];
    /**
     * Subscribe to the result of a query. The listener is called once with the
     * current result and again after every local write, push, pull or decision
     * that changes the result.
     */
    watchQuery(collection: string, listener: (records: ClientRecord[]) => void, options?: {
        filter?: (record: ClientRecord) => boolean;
    }): () => void;
    heldWrites(): HeldOperation[];
    rejectedWrites(): RejectedOperation[];
    discardRejected(opId: string): Promise<void>;
    retryRejected(opId: string): Promise<void>;
    status(): ResyncStatus;
    subscribe(listener: () => void): () => void;
    on(event: ResyncEvent, listener: (payload?: unknown) => void): () => void;
    private emit;
    private emitChange;
    private runQuery;
    private refreshQuerySubscriptions;
    private startEventStream;
    private stopEventStream;
    private scheduleWakeup;
    private scheduleStreamRetry;
    private ensureLoaded;
    private persist;
    private bindBrowserListeners;
    private unbindBrowserListeners;
    private startPolling;
    private token;
    private request;
    private handshake;
    private runSync;
    private handleSyncError;
    private scheduleRetry;
    private queueSync;
    private enqueue;
    private fmtOp;
    /**
     * Take the next push batch. A group is never split across push requests:
     * groups are added whole until the batch reaches PUSH_BATCH. A unit larger
     * than PUSH_BATCH (only possible from an older persisted outbox) is sent
     * alone so it stays atomic.
     */
    private nextPushBatch;
    private pushOutbox;
    private removeFromOutbox;
    private applyServerRecord;
    private pullChanges;
    private applyDecision;
    private materialize;
}
export default ResyncClient;
