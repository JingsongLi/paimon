/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

const assert = require('node:assert/strict');
const test = require('node:test');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const {docsBranches} = require('./docs-branches');
const {docsRevision, syncRustDocs} = require('./sync-rust-docs');

test('only the 2.2 CI preview may use a pinned commit before the Rust branch exists', () => {
  const preview = 'a'.repeat(40);
  const release = 'b'.repeat(40);
  assert.equal(docsRevision('release-2.2', release, preview), release);
  assert.equal(docsRevision('release-2.2', '', preview), preview);
  assert.throws(() => docsRevision('release-2.2', ''), /Missing/);
  assert.throws(() => docsRevision('release-2.2', '', 'main'), /Missing/);
  assert.throws(() => docsRevision('release-2.3', '', preview), /Missing/);
  assert.throws(() => docsRevision('main', '', preview), /Missing/);
});

test('master and development previews track Rust main', () => {
  const site = {baseUrl: '/docs/master/', customFields: {branch: 'master'}};
  for (const ref of ['master', 'docs/feature', '']) {
    assert.deepEqual(docsBranches(site, ref), {paimon: 'master', rust: 'main'});
  }
});

test('versioned sites, release checkouts and release PRs use the matching Rust branch', () => {
  const defaults = {baseUrl: '/docs/master/', customFields: {branch: 'master'}};
  const expected = {paimon: 'release-2.2', rust: 'release-2.2'};
  assert.deepEqual(docsBranches(defaults, 'release-2.2'), expected);
  assert.deepEqual(docsBranches({...defaults, baseUrl: '/docs/2.2/'}, 'master'), expected);
  assert.deepEqual(docsBranches({...defaults, customFields: {branch: 'release-2.2'}}, ''), expected);
});

test('edit links point to the repository that owns the page', () => {
  const {presets, customFields} = require('../docusaurus.config');
  const {editUrl} = presets[0][1].docs;
  for (const section of ['rust', 'pypaimon']) {
    assert.equal(editUrl({docPath: `${section}/nested/guide.mdx`}),
      `https://github.com/apache/paimon-rust/edit/${customFields.rustBranch}/docs/${section}/pages/nested/guide.mdx`);
  }
  assert.equal(editUrl({docPath: 'program-api/rust-api.md'}),
    `https://github.com/apache/paimon/edit/${customFields.branch}/docs/docs/program-api/rust-api.md`);
});

test('imports both Docusaurus sections without rewriting Markdown or MDX', t => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'paimon-docs-'));
  t.after(() => fs.rmSync(dir, {recursive: true, force: true}));
  const source = path.join(dir, 'source');
  const site = path.join(dir, 'site');
  const write = (name, contents) => {
    const file = path.join(source, name);
    fs.mkdirSync(path.dirname(file), {recursive: true});
    fs.writeFileSync(file, contents);
  };
  const read = name => fs.readFileSync(path.join(site, name), 'utf8');
  const mdx = '---\ntitle: Reading\n---\n\nimport Tabs from "@theme/Tabs";\n\n<Tabs />\n';
  const rust = '---\ntitle: Rust\n---\n\n:::note\nRead this first.\n:::\n';
  write('rust/pages/index.md', rust);
  write('rust/pages/release/img/diagram.png', 'diagram');
  write('rust/sidebar.json', '{"items":["rust/index"]}');
  write('pypaimon/pages/index.md', '# PyPaimon\n');
  write('pypaimon/pages/reading.mdx', mdx);
  write('pypaimon/sidebar.json', '{"items":["pypaimon/reading"]}');
  write('static/img/pypaimon/overview.svg', '<svg/>');
  write('static/img/lerobot-data-model.svg', '<svg id="lerobot"/>');

  syncRustDocs(source, site);
  assert.equal(read('docs/rust/index.md'), rust);
  assert.equal(read('docs/rust/sidebar.json'), '{"items":["rust/index"]}');
  assert.equal(read('docs/rust/release/img/diagram.png'), 'diagram');
  assert.equal(read('docs/pypaimon/reading.mdx'), mdx);
  assert.equal(read('docs/pypaimon/sidebar.json'), '{"items":["pypaimon/reading"]}');
  assert.equal(read('static/img/pypaimon/overview.svg'), '<svg/>');
  assert.equal(read('static/img/lerobot-data-model.svg'), '<svg id="lerobot"/>');

  fs.unlinkSync(path.join(source, 'pypaimon/pages/reading.mdx'));
  write('pypaimon/sidebar.json', '{"items":["pypaimon/index"]}');
  syncRustDocs(source, site);
  assert.ok(!fs.existsSync(path.join(site, 'docs/pypaimon/reading.mdx')));

  fs.unlinkSync(path.join(site, 'docs/pypaimon/.generated'));
  assert.throws(() => syncRustDocs(source, site), /Refusing to replace/);
  assert.equal(read('docs/pypaimon/index.md'), '# PyPaimon\n');
});
