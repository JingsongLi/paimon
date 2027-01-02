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

const {spawnSync} = require('node:child_process');

function checkoutBranch() {
  if (process.env.GITHUB_BASE_REF) return process.env.GITHUB_BASE_REF;
  return spawnSync('git', ['branch', '--show-current'], {
    cwd: __dirname, encoding: 'utf8',
  }).stdout?.trim() || process.env.GITHUB_REF_NAME;
}

function docsBranches({baseUrl, customFields}, checkout = checkoutBranch()) {
  // paimon-website sets baseUrl before building each version. A freshly cut
  // release branch can still have the master defaults in docusaurus.config.js.
  const version = /^\/docs\/(\d+\.\d+(?:\.\d+)?)\/?$/.exec(baseUrl);
  const release = [customFields.branch, checkout].find(name => /^release-\d+\.\d+(?:\.\d+)?$/.test(name));
  const paimon = version ? `release-${version[1]}` : release || 'master';
  return {paimon, rust: paimon === 'master' ? 'main' : paimon};
}

module.exports = {docsBranches};
