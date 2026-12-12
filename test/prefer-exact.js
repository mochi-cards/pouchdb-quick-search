'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const PouchDB = require(process.env.POUCHDB_MODULE || 'pouchdb-memory');
PouchDB.plugin(require('../'));

test('preferExact promotes original tokens without changing scores or membership', async function () {
  const db = new PouchDB(require('path').join(require('os').tmpdir(), 'quick-search-' + process.pid));
  const fields = ['text'];
  try {
    await db.bulkDocs([
      {_id: 'partial', text: 'object studies'},
      {_id: 'exact', text: 'objective study and several additional words'},
      {_id: 'mixed', text: 'objective studies'}
    ]);
    await db.search({fields, build: true});
    async function search(query, options) {
      return (await db.search({fields, query, stale: 'ok', ...options})).rows;
    }
    for (const query of ['Objective', 'study', 'objective study', 'study objective']) {
      const before = await search(query);
      const after = await search(query, {preferExact: true});
      assert.equal(before.length, 3);
      assert.ok(before.every(row => !('exact' in row)));
      assert.deepEqual(after.filter(row => row.exact).map(row => row.id).sort(),
        query === 'Objective' ? ['exact', 'mixed'] : ['exact']);
      assert.deepEqual(after.map(row => [row.id, row.score]).sort(),
        before.map(row => [row.id, row.score]).sort());
      assert.equal((await search(query, {preferExact: true, limit: 1}))[0].exact, true);
    }
  } finally {
    await db.destroy();
  }
});
