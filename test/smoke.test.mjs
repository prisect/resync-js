import assert from 'node:assert/strict';
import test from 'node:test';
import { ResyncClient, MemoryStore } from '../dist/index.js';

test('exports ResyncClient and MemoryStore', () => {
  assert.equal(typeof ResyncClient, 'function');
  assert.equal(typeof MemoryStore, 'function');
});

test('MemoryStore saves and loads a snapshot', async () => {
  const store = new MemoryStore();
  await store.save('{"ok":true}');
  assert.equal(await store.load(), '{"ok":true}');
});
