# resync-sdk

Client SDK for Resync. It stores local writes and their outbox operations together, pushes the outbox with backoff, pulls changes with a cursor, and replays pending operations on top.

## Install

```bash
npm install resync-sdk
```

## Quick start

```ts
import { ResyncClient } from 'resync-sdk';

const resync = new ResyncClient({
  projectId: 'your-project-id',
  projectKey: 'resync_pk_...',
  url: 'https://sync.example.com',
  getToken: async () => {
    const res = await fetch('https://your-backend.example/resync-token');
    const { token } = await res.json();
    return token;
  },
  schemaVersion: 'v2',
});

await resync.connect();

await resync.insert('jobs', 'job_481', { title: 'Fix boiler' }, { scope: 'job:481' });
await resync.update('jobs', 'job_481', { status: 'done' });
await resync.delete('jobs', 'job_481');

// Accepted, held, or rejected as one unit.
await resync.batch([
  { op: 'update', collection: 'jobs', recordId: 'job_481', data: { status: 'closed' } },
  { op: 'insert', collection: 'payments', recordId: 'pay_1', data: { total: 42 } },
]);

await resync.sync();
```

`schemaVersion` is optional. It defaults to the server's active schema.

## Reading data

`resync.get(collection, recordId)` and `resync.list(collection)` return server records with pending outbox and held writes applied in order.

`resync.query(collection, filter?)` returns the records for a query. `resync.watchQuery(collection, listener, { filter })` calls the listener now and again when a write, push, pull, or held decision changes the result.

## Online and offline

`resync.setOnline(false)` pauses sync and keeps writes in the outbox. `resync.setOnline(true)` sends them. In a browser, online and offline events are wired for you.

`resync.status()` returns `online`, `connected`, `syncing`, `pending`, `held`, `rejected`, `cursor`, `schemaVersion`, and `upgradeRequired`.

`resync.subscribe(fn)` fires on data or status changes. `resync.on(event, fn)` handles `change`, `status`, `held`, `rejected`, and `decision`.

If a user loses access to a scope, the next pull deletes the local copy of that scope. Records still readable under a new scope pattern stay. Pending outbox writes for that scope are kept and pushed. The server holds them with `access_removed`, and the SDK shows them as held until the decision arrives.

## Held writes

A held write stays visible locally and appears in `resync.heldWrites()`. When a reviewer approves or declines it, the next pull sends the decision.

Declined operations move to the error inbox. Read them with `resync.rejectedWrites()`, then call `resync.retryRejected(opId)` or `resync.discardRejected(opId)`.

When the server asks for an upgrade (`upgrade_required`), the outbox stays. After the app updates, call `resync.setSchemaVersion('v3', migrateFn)` to migrate pending operations, then sync again.

## Stores

Pass `store` to use your own storage:

```ts
interface ResyncStore {
  load(): Promise<string | null>;
  save(value: string): Promise<void>;
}
```

The default is a JSON snapshot in `localStorage` in browsers, and `MemoryStore` elsewhere.

## Conflicts

Each write sends `base_seq`, the last server record sequence the SDK saw. A field with `"conflict": "reject_if_stale"` rejects a stale write with code `stale`. A field with `"conflict": "additive"` adds numbers or appends array items on the server. Records downcast for an older `schemaVersion` apply as normal server records.

## Realtime

HTTP sync uses `hello`, `push`, and `pull`. The SDK also opens a server-sent events stream as a wake-up signal, so a change on another device starts a pull.

The stream uses a short-lived ticket from `POST /api/v1/sync/events/ticket`. Only the ticket goes in the URL. The user token stays in the HTTP `Authorization` header. The SDK mints a new ticket on each reconnect. If a `client_id` is sent in the ticket request, the stream query must send the same one.

Wake-ups are debounced, so one pull runs per burst. Set `wakeupDebounceMs` to change the 300 ms default. HTTP still works if the stream is down. Pass `realtime: false` to turn the stream off; this is required when `autoSync` is `false`. Set `pollIntervalMs` to use polling.

`autoSync` defaults to `true`. Pass `autoSync: false` to call `sync()` yourself.

`retryRejected(opId)` starts a new attempt with a new op id and the latest `base_seq`. Network retries of an outbox operation reuse the saved op id, so the server deduplicates them by `(project, client, op)`.

A pending held write stays visible in local reads until the server sends its decision. After a rejection, the SDK removes the local overlay and moves the operation to the error inbox.

## License

MIT
