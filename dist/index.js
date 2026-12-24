/**
 * Resync client SDK.
 *
 * Local writes are saved with their pending operation in one store write.
 * The outbox is pushed with retries; held writes stay visible locally until a
 * reviewer approves or declines them. Server changes are pulled with a cursor
 * and pending local operations are replayed on top (rebase).
 */
export class MemoryStore {
    value = null;
    async load() {
        return this.value;
    }
    async save(value) {
        this.value = value;
    }
}
export class LocalStorageStore {
    key;
    constructor(key) {
        this.key = key;
    }
    async load() {
        if (typeof window === 'undefined' || !window.localStorage)
            return null;
        return window.localStorage.getItem(this.key);
    }
    async save(value) {
        if (typeof window === 'undefined' || !window.localStorage)
            return;
        window.localStorage.setItem(this.key, value);
    }
}
export class ResyncError extends Error {
    status;
    code;
    constructor(message, status = 0, code) {
        super(message);
        this.name = 'ResyncError';
        this.status = status;
        this.code = code;
    }
}
const PROTOCOL_VERSION = 1;
const PUSH_BATCH = 200;
function keyOf(collection, recordId) {
    return `${collection}\u0000${recordId}`;
}
function randomId() {
    const cryptoApi = globalThis.crypto;
    if (cryptoApi?.randomUUID)
        return cryptoApi.randomUUID();
    return `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
}
function cloneData(data) {
    return JSON.parse(JSON.stringify(data));
}
function wildcardMatch(pattern, text) {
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
        }
        else if (pi < p.length && p[pi] === '*') {
            star = pi;
            pi += 1;
            mark = ti;
        }
        else if (star >= 0) {
            pi = star + 1;
            mark += 1;
            ti = mark;
        }
        else {
            return false;
        }
    }
    while (pi < p.length && p[pi] === '*')
        pi += 1;
    return pi === p.length;
}
function looksLikeNetworkError(error) {
    if (error instanceof ResyncError)
        return error.status === 0 || error.status >= 500 || error.status === 429;
    return true;
}
export class ResyncClient {
    projectId;
    projectKey;
    url;
    store;
    fetchImpl;
    getTokenFn;
    staticToken;
    autoSync;
    retryBaseMs;
    retryMaxMs;
    pollIntervalMs;
    explicitSchemaVersion;
    realtimeEnabled;
    wakeupDebounceMs;
    state;
    loaded = false;
    loadPromise = null;
    saveChain = Promise.resolve();
    onlineFlag;
    connectedFlag = false;
    syncingFlag = false;
    upgradeRequiredFlag = false;
    lastErrorFlag = null;
    closed = false;
    syncPromise = null;
    retryTimer = null;
    retryAttempt = 0;
    pollTimer = null;
    queueTimer = null;
    streamAbort = null;
    streamRetryTimer = null;
    streamDisabled = false;
    wakeupTimer = null;
    querySubscriptions = new Set();
    browserListenersBound = false;
    onBrowserOnline = () => this.setOnline(true);
    onBrowserOffline = () => this.setOnline(false);
    listeners = new Map();
    constructor(options) {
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
    async connect() {
        await this.ensureLoaded();
        this.bindBrowserListeners();
        if (!this.onlineFlag) {
            this.emit('status');
            return;
        }
        try {
            await this.handshake();
            if (this.connectedFlag)
                await this.sync();
        }
        catch (error) {
            this.handleSyncError(error);
        }
        if (this.pollIntervalMs > 0)
            this.startPolling();
        if (this.connectedFlag)
            this.startEventStream();
    }
    close() {
        this.closed = true;
        this.unbindBrowserListeners();
        if (this.retryTimer)
            clearTimeout(this.retryTimer);
        if (this.queueTimer)
            clearTimeout(this.queueTimer);
        if (this.pollTimer)
            clearInterval(this.pollTimer);
        if (this.streamRetryTimer)
            clearTimeout(this.streamRetryTimer);
        if (this.wakeupTimer)
            clearTimeout(this.wakeupTimer);
        this.retryTimer = null;
        this.queueTimer = null;
        this.pollTimer = null;
        this.streamRetryTimer = null;
        this.wakeupTimer = null;
        this.stopEventStream();
    }
    setOnline(online) {
        if (this.onlineFlag === online)
            return;
        this.onlineFlag = online;
        this.emit('status');
        if (online && !this.closed) {
            this.retryAttempt = 0;
            this.queueSync(0);
            if (this.connectedFlag)
                this.startEventStream();
        }
        else if (!online) {
            this.stopEventStream();
        }
    }
    /**
     * Local migrator hook: move pending operations to a new schema version.
     * Pass a migrate function to change op data to the new shape when needed.
     */
    setSchemaVersion(version, migrate) {
        const rewrite = (op) => {
            if (op.schema_version === version)
                return;
            op.schema_version = version;
            if (migrate && op.op !== 'delete') {
                op.data = cloneData(migrate({ ...op, data: cloneData(op.data) }));
            }
        };
        for (const op of this.state.outbox)
            rewrite(op);
        for (const op of this.state.held)
            rewrite(op);
        this.state.schemaVersion = version;
        this.upgradeRequiredFlag = false;
        this.lastErrorFlag = null;
        void this.persist().catch(() => { });
        this.queueSync(0);
        this.emit('status');
    }
    async sync() {
        await this.ensureLoaded();
        if (this.closed || !this.onlineFlag) {
            this.emit('status');
            return;
        }
        if (this.syncPromise)
            return this.syncPromise;
        const task = this.runSync();
        this.syncPromise = task;
        try {
            await task;
        }
        finally {
            this.syncPromise = null;
        }
    }
    // ---------- local API ----------
    async insert(collection, recordId, data, options = {}) {
        return this.enqueue('upsert', collection, recordId, data, options.scope);
    }
    async update(collection, recordId, patch, options = {}) {
        return this.enqueue('update', collection, recordId, patch, options.scope);
    }
    async delete(collection, recordId, options = {}) {
        return this.enqueue('delete', collection, recordId, {}, options.scope);
    }
    /**
     * Queue several operations as one atomic group. The server accepts, holds
     * or rejects the whole group together.
     */
    async batch(operations) {
        await this.ensureLoaded();
        if (operations.length === 0)
            return [];
        if (operations.length > PUSH_BATCH) {
            throw new ResyncError(`A batch can hold at most ${PUSH_BATCH} operations. Split it into smaller batches.`, 0, 'batch_too_large');
        }
        const groupId = randomId();
        const currentRecords = this.materialize();
        const ids = [];
        for (const item of operations) {
            if (!item.collection || !item.recordId) {
                throw new ResyncError('collection and recordId are required.', 0, 'invalid_operation');
            }
            const data = item.data ?? {};
            if (item.op !== 'delete' && (typeof data !== 'object' || data === null || Array.isArray(data))) {
                throw new ResyncError('data must be a JSON object.', 0, 'invalid_operation');
            }
            const current = currentRecords.get(keyOf(item.collection, item.recordId));
            const outboxOp = {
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
    get(collection, recordId) {
        const record = this.materialize().get(keyOf(collection, recordId));
        return record ? cloneData(record.data) : null;
    }
    list(collection) {
        const records = [];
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
    query(collection, filter) {
        return this.list(collection).filter((record) => (filter ? filter(record) : true));
    }
    /**
     * Subscribe to the result of a query. The listener is called once with the
     * current result and again after every local write, push, pull or decision
     * that changes the result.
     */
    watchQuery(collection, listener, options = {}) {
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
        }
        catch {
            // Listener errors must not break sync.
        }
        return () => {
            this.querySubscriptions.delete(subscription);
        };
    }
    heldWrites() {
        return this.state.held.map((item) => ({ ...item, data: cloneData(item.data) }));
    }
    rejectedWrites() {
        return this.state.inbox.map((item) => ({ ...item, data: cloneData(item.data) }));
    }
    async discardRejected(opId) {
        await this.ensureLoaded();
        const before = this.state.inbox.length;
        this.state.inbox = this.state.inbox.filter((item) => item.op_id !== opId);
        if (this.state.inbox.length !== before) {
            await this.persist();
            this.emit('rejected');
            this.emit('change');
        }
    }
    async retryRejected(opId) {
        await this.ensureLoaded();
        const found = this.state.inbox.find((item) => item.op_id === opId);
        if (!found)
            return;
        this.state.inbox = this.state.inbox.filter((item) => item.op_id !== opId);
        // A user retry is a new attempt: give it a new op id and rebase it on the
        // latest server record sequence the device has.
        const current = this.materialize().get(keyOf(found.collection, found.record_id));
        const retried = {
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
    status() {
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
    subscribe(listener) {
        return this.on('change', listener);
    }
    on(event, listener) {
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
    emit(event, payload) {
        const set = this.listeners.get(event);
        if (set) {
            for (const listener of set) {
                try {
                    listener(payload);
                }
                catch {
                    // Listener errors must not break sync.
                }
            }
        }
        if (event === 'change')
            this.refreshQuerySubscriptions();
    }
    emitChange() {
        this.emit('change');
        this.emit('status');
    }
    runQuery(subscription) {
        return this.list(subscription.collection).filter((record) => subscription.filter ? subscription.filter(record) : true);
    }
    refreshQuerySubscriptions() {
        if (this.querySubscriptions.size === 0)
            return;
        for (const subscription of this.querySubscriptions) {
            let result;
            try {
                result = this.runQuery(subscription);
            }
            catch {
                continue;
            }
            const text = JSON.stringify(result);
            if (text === subscription.last)
                continue;
            subscription.last = text;
            try {
                subscription.listener(result);
            }
            catch {
                // Listener errors must not break sync.
            }
        }
    }
    startEventStream() {
        if (!this.realtimeEnabled ||
            !this.autoSync ||
            this.closed ||
            this.streamDisabled ||
            this.streamAbort ||
            !this.onlineFlag) {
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
                let ticket;
                try {
                    const minted = await this.request('/api/v1/sync/events/ticket', { client_id: this.state.clientId });
                    ticket = minted.ticket;
                }
                catch (error) {
                    if (error instanceof ResyncError && (error.status === 403 || error.status === 404)) {
                        this.streamDisabled = true;
                        retry = false;
                        return;
                    }
                    throw error;
                }
                const response = await this.fetchImpl(`${this.url}/api/v1/sync/events?client_id=${encodeURIComponent(this.state.clientId)}&ticket=${encodeURIComponent(ticket)}`, {
                    method: 'GET',
                    headers: {
                        Accept: 'text/event-stream',
                        'X-Resync-Project-Id': this.projectId,
                    },
                    signal: controller.signal,
                });
                if (response.status === 403 || response.status === 404) {
                    this.streamDisabled = true;
                    retry = false;
                    return;
                }
                if (!response.ok || !response.body)
                    return;
                // The stream is open now. Pull once to catch changes that landed while
                // the previous stream was down or this one was opening.
                this.scheduleWakeup();
                const reader = response.body.getReader();
                const decoder = new TextDecoder();
                let buffer = '';
                while (!controller.signal.aborted) {
                    const { value, done } = await reader.read();
                    if (done)
                        break;
                    buffer += decoder.decode(value, { stream: true });
                    let boundary = buffer.indexOf('\n\n');
                    while (boundary >= 0) {
                        const block = buffer.slice(0, boundary);
                        buffer = buffer.slice(boundary + 2);
                        let eventName = 'message';
                        const dataLines = [];
                        for (const line of block.split(/\r?\n/)) {
                            if (line.startsWith('event:'))
                                eventName = line.slice(6).trim();
                            else if (line.startsWith('data:'))
                                dataLines.push(line.slice(5).trim());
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
            }
            catch {
                // No stream: polling and the next sync still work over HTTP.
            }
            finally {
                if (this.streamAbort === controller)
                    this.streamAbort = null;
                if (retry && !this.closed && !this.streamDisabled && this.onlineFlag) {
                    this.scheduleStreamRetry();
                }
            }
        })();
    }
    stopEventStream() {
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
    scheduleWakeup() {
        if (this.closed || !this.onlineFlag)
            return;
        if (this.wakeupTimer)
            return;
        this.wakeupTimer = setTimeout(() => {
            this.wakeupTimer = null;
            if (!this.closed && this.onlineFlag)
                this.sync().catch(() => { });
        }, this.wakeupDebounceMs);
        const maybeTimer = this.wakeupTimer;
        maybeTimer.unref?.();
    }
    scheduleStreamRetry() {
        if (this.streamRetryTimer || this.closed || this.streamDisabled)
            return;
        this.streamRetryTimer = setTimeout(() => {
            this.streamRetryTimer = null;
            if (!this.closed && this.onlineFlag && this.connectedFlag)
                this.startEventStream();
        }, 2000);
        const maybeTimer = this.streamRetryTimer;
        maybeTimer.unref?.();
    }
    async ensureLoaded() {
        if (this.loaded)
            return;
        if (this.loadPromise)
            return this.loadPromise;
        this.loadPromise = (async () => {
            const raw = await this.store.load();
            if (raw) {
                try {
                    const parsed = JSON.parse(raw);
                    this.state = {
                        version: 1,
                        clientId: typeof parsed.clientId === 'string' && parsed.clientId
                            ? parsed.clientId
                            : this.state.clientId,
                        cursor: typeof parsed.cursor === 'number' && parsed.cursor >= 0 ? parsed.cursor : 0,
                        scopes: Array.isArray(parsed.scopes)
                            ? parsed.scopes.filter((item) => typeof item === 'string')
                            : [],
                        schemaVersion: this.explicitSchemaVersion
                            ? this.state.schemaVersion
                            : typeof parsed.schemaVersion === 'string'
                                ? parsed.schemaVersion
                                : this.state.schemaVersion,
                        nextOrder: typeof parsed.nextOrder === 'number'
                            ? parsed.nextOrder
                            : (parsed.outbox?.length ?? 0) + (parsed.held?.length ?? 0) + 1,
                        serverRecords: parsed.serverRecords && typeof parsed.serverRecords === 'object'
                            ? parsed.serverRecords
                            : {},
                        outbox: Array.isArray(parsed.outbox) ? parsed.outbox : [],
                        held: Array.isArray(parsed.held) ? parsed.held : [],
                        inbox: Array.isArray(parsed.inbox) ? parsed.inbox : [],
                    };
                }
                catch {
                    // Corrupt local data: keep the generated state instead of crashing.
                }
            }
            this.loaded = true;
            this.emit('status');
        })();
        try {
            await this.loadPromise;
        }
        finally {
            this.loadPromise = null;
        }
    }
    persist() {
        const snapshot = JSON.stringify(this.state);
        this.saveChain = this.saveChain
            .catch(() => { })
            .then(() => this.store.save(snapshot));
        return this.saveChain;
    }
    bindBrowserListeners() {
        if (this.browserListenersBound || typeof window === 'undefined')
            return;
        window.addEventListener('online', this.onBrowserOnline);
        window.addEventListener('offline', this.onBrowserOffline);
        this.browserListenersBound = true;
    }
    unbindBrowserListeners() {
        if (!this.browserListenersBound || typeof window === 'undefined')
            return;
        window.removeEventListener('online', this.onBrowserOnline);
        window.removeEventListener('offline', this.onBrowserOffline);
        this.browserListenersBound = false;
    }
    startPolling() {
        if (this.pollTimer)
            return;
        this.pollTimer = setInterval(() => {
            if (this.onlineFlag && !this.closed) {
                this.sync().catch(() => { });
            }
        }, this.pollIntervalMs);
        const maybeTimer = this.pollTimer;
        maybeTimer.unref?.();
    }
    async token() {
        const value = this.getTokenFn ? await this.getTokenFn() : this.staticToken;
        if (!value)
            throw new ResyncError('No user token available.', 401, 'auth');
        return value;
    }
    async request(path, body) {
        const token = await this.token();
        let response;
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
        }
        catch {
            throw new ResyncError('Could not reach the Resync server.', 0, 'network');
        }
        const data = (await response.json().catch(() => ({})));
        if (!response.ok) {
            const message = typeof data.error === 'string' ? data.error : `Request failed (${response.status})`;
            throw new ResyncError(message, response.status, 'http');
        }
        return data;
    }
    async handshake() {
        const result = await this.request('/api/v1/sync/hello', {
            client_id: this.state.clientId,
            cursor: this.state.cursor,
            schema_version: this.state.schemaVersion || undefined,
            protocol_version: PROTOCOL_VERSION,
            pending_ops: this.state.outbox.length + this.state.held.length,
        });
        if (result.project_id && result.project_id !== this.projectId) {
            throw new ResyncError('This user token belongs to a different project.', 403, 'project_mismatch');
        }
        if (!this.explicitSchemaVersion && result.server_schema_version) {
            this.state.schemaVersion = result.server_schema_version;
        }
        if (!this.state.schemaVersion)
            this.state.schemaVersion = 'v1';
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
    async runSync() {
        this.syncingFlag = true;
        this.emit('status');
        try {
            if (!this.connectedFlag || this.upgradeRequiredFlag) {
                const ready = await this.handshake();
                if (!ready)
                    return;
            }
            await this.pushOutbox();
            await this.pullChanges();
            this.retryAttempt = 0;
            this.lastErrorFlag = null;
            this.connectedFlag = true;
            this.startEventStream();
        }
        catch (error) {
            this.handleSyncError(error);
            throw error;
        }
        finally {
            this.syncingFlag = false;
            await this.persist().catch(() => { });
            this.emitChange();
        }
    }
    handleSyncError(error) {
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
    scheduleRetry() {
        if (this.closed || !this.autoSync)
            return;
        if (this.retryTimer)
            clearTimeout(this.retryTimer);
        const delay = Math.min(this.retryMaxMs, this.retryBaseMs * 2 ** Math.min(this.retryAttempt, 10));
        this.retryAttempt += 1;
        this.retryTimer = setTimeout(() => {
            this.retryTimer = null;
            if (!this.closed && this.onlineFlag) {
                this.sync().catch(() => { });
            }
        }, delay);
        const maybeTimer = this.retryTimer;
        maybeTimer.unref?.();
    }
    queueSync(delay) {
        if (this.closed || !this.autoSync || !this.onlineFlag)
            return;
        if (this.queueTimer)
            return;
        this.queueTimer = setTimeout(() => {
            this.queueTimer = null;
            if (!this.closed && this.onlineFlag) {
                this.sync().catch(() => { });
            }
        }, delay);
        const maybeTimer = this.queueTimer;
        maybeTimer.unref?.();
    }
    async enqueue(op, collection, recordId, data, scope) {
        await this.ensureLoaded();
        if (!collection || !recordId) {
            throw new ResyncError('collection and recordId are required.', 0, 'invalid_operation');
        }
        if (op !== 'delete' && (typeof data !== 'object' || data === null || Array.isArray(data))) {
            throw new ResyncError('data must be a JSON object.', 0, 'invalid_operation');
        }
        const current = this.materialize().get(keyOf(collection, recordId));
        const effectiveScope = scope?.trim() || current?.scope || 'team:default';
        const outboxOp = {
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
    fmtOp(op) {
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
    nextPushBatch() {
        const batch = [];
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
            if (batch.length > 0 && batch.length + unitSize > PUSH_BATCH)
                break;
            for (let cursor = index; cursor < end; cursor += 1) {
                batch.push(this.state.outbox[cursor]);
            }
            index = end;
        }
        return batch;
    }
    async pushOutbox() {
        if (this.state.outbox.length === 0)
            return;
        let rounds = 0;
        while (this.state.outbox.length > 0 && rounds < 20) {
            rounds += 1;
            if (this.upgradeRequiredFlag)
                return;
            const batch = this.nextPushBatch();
            const batchIds = new Set(batch.map((item) => item.op_id));
            const response = await this.request('/api/v1/sync/push', {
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
                if (!result)
                    continue;
                if (result.status === 'accept') {
                    this.removeFromOutbox(op.op_id);
                    if (result.record)
                        this.applyServerRecord(result.record);
                    progressed = true;
                }
                else if (result.status === 'hold') {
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
                }
                else {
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
            if (hitUpgrade)
                return;
            // Drop any ops no longer present; if the server skipped an op, keep it.
            for (const id of batchIds) {
                // No-op: kept ops remain in outbox for retry.
                void id;
            }
            if (!progressed)
                return;
        }
    }
    removeFromOutbox(opId) {
        this.state.outbox = this.state.outbox.filter((item) => item.op_id !== opId);
    }
    applyServerRecord(record) {
        const key = keyOf(record.collection, record.record_id);
        if (record.deleted) {
            delete this.state.serverRecords[key];
        }
        else {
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
    async pullChanges() {
        const response = await this.request('/api/v1/sync/pull', {
            client_id: this.state.clientId,
            cursor: this.state.cursor,
            schema_version: this.state.schemaVersion || undefined,
            pending_ops: this.state.outbox.length + this.state.held.length,
        });
        if (response.snapshot) {
            this.state.serverRecords = {};
        }
        else {
            const readableScopes = Array.isArray(response.scopes) ? response.scopes : [];
            for (const pattern of response.remove_scopes ?? []) {
                for (const [key, record] of Object.entries(this.state.serverRecords)) {
                    if (!wildcardMatch(pattern, record.scope))
                        continue;
                    // Keep records that are still readable under a new scope pattern.
                    if (readableScopes.some((next) => wildcardMatch(next, record.scope)))
                        continue;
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
        if (Array.isArray(response.scopes))
            this.state.scopes = response.scopes;
        for (const decision of response.decisions ?? []) {
            this.applyDecision(decision);
        }
        await this.persist();
    }
    applyDecision(decision) {
        for (const opId of decision.op_ids ?? []) {
            const held = this.state.held.find((item) => item.op_id === opId);
            if (!held)
                continue;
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
    materialize() {
        const map = new Map();
        for (const record of Object.values(this.state.serverRecords)) {
            if (record.deleted)
                continue;
            map.set(keyOf(record.collection, record.record_id), {
                collection: record.collection,
                recordId: record.record_id,
                scope: record.scope,
                data: cloneData(record.data),
                seq: record.seq ?? 0,
            });
        }
        const pending = [...this.state.outbox, ...this.state.held].sort((a, b) => (a.order ?? 0) - (b.order ?? 0));
        for (const op of pending) {
            const key = keyOf(op.collection, op.record_id);
            if (op.op === 'delete') {
                map.delete(key);
            }
            else if (op.op === 'upsert') {
                const previous = map.get(key);
                map.set(key, {
                    collection: op.collection,
                    recordId: op.record_id,
                    scope: op.scope,
                    data: cloneData(op.data),
                    seq: previous?.seq ?? 0,
                });
            }
            else {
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
