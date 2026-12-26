/*
 * Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */

// Issue #15819: the Links tab of a database lists, creates and drops its links to other databases.
// Run with:
//
//     node --test studio/test/database-links-tab.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const STATIC = path.join(__dirname, "..", "src", "main", "resources", "static");
const read = (name) => fs.readFileSync(path.join(STATIC, name), "utf8");

function studio(answers) {
  const calls = [];
  const state = { list: null, database: "orders", prompt: null, confirm: null, notified: [] };
  const context = {
    console,
    document: { addEventListener: () => {} },
    window: { addEventListener: () => {} },
    CSS: { escape: (s) => s },
    globalCredentials: "x",
    globalDatabaseList: ["orders", "pro'ducts"],
    getCurrentDatabase: () => state.database,
    globalNotify: (title, message) => state.notified.push(message),
    globalNotifyError: (message) => state.notified.push(message),
    globalPrompt: (title, html, button, callback) => { state.prompt = { html, callback }; },
    globalConfirm: (title, text, icon, yes) => { state.confirm = { text, yes }; },
    $: () => ({ html: (h) => { state.list = h; } }),
    jQuery: { ajax: (request) => {
      const call = { url: request.url, command: JSON.parse(request.data).command };
      calls.push(call);
      const answer = answers(call);
      const chain = {
        done: (f) => { if (!answer.error) { if (answer.later) state.later = () => f(answer); else f(answer); } return chain; },
        fail: (f) => { if (answer.error) f({ responseText: answer.error }); return chain; }
      };
      return chain;
    } }
  };
  vm.createContext(context);
  const slice = (file, from, to) => {
    const source = read(file);
    const start = source.indexOf(from);
    assert.ok(start >= 0, file + " no longer has " + from);
    const end = to ? source.indexOf(to, start) : source.length;
    assert.ok(end > start, file + " no longer has " + to);
    vm.runInContext(source.substring(start, end), context);
  };
  slice("js/studio-utils.js", "function escapeHtml(", "/**");
  slice("js/studio-utils.js", "function encodeDatabaseName(", "/**");
  slice("js/studio-utils.js", "function quoteSqlName(", "/**");
  slice("js/studio-actions.js", "var STUDIO_ACTIONS", "function studioResolveActionArgs(");
  slice("js/studio-database.js", "// ===== Links Tab");
  return { context, calls, state };
}

const LINK = { id: 1, database: "pro<b>", available: false };

test("the links are listed, escaped, each with its drop button", () => {
  const { context, calls, state } = studio(() => ({ result: [LINK] }));
  context.loadDatabaseLinks();
  assert.deepEqual(calls, [{ url: "api/v1/command/orders", command: "SELECT FROM schema:databaseLinks" }]);
  assert.match(state.list, /<td>1<\/td><td>pro&lt;b&gt;<\/td><td>Not available<\/td>/);
  assert.match(state.list, /data-on-click="dropDatabaseLink" data-args="\[&quot;orders&quot;,&quot;pro&lt;b&gt;&quot;\]"/);
});

test("the answer for a database that is no longer the current one is not shown", () => {
  const { context, state } = studio(() => ({ result: [LINK], later: true }));
  context.loadDatabaseLinks();
  state.database = "other";
  state.later();
  assert.equal(state.list, "");
});

test("the two databases are linked, or one only when asked", () => {
  const { context, calls, state } = studio(() => ({ result: [] }));
  context.createDatabaseLink();
  assert.match(state.prompt.html, /<option value='pro&#0?39;ducts'>/);
  assert.doesNotMatch(state.prompt.html, /<option value='orders'>/);
  // globalPrompt() hands over the value of the fields, lists included; the one of a checkbox does not say whether it is checked
  assert.match(read("js/studio-utils.js"), /body\.querySelectorAll\('input, textarea, select'\)/);
  assert.match(state.prompt.html, /<select [^>]*id='inputLinkDirection'><option value='both' selected>/);
  assert.doesNotMatch(state.prompt.html, /checkbox/);
  state.prompt.callback({ inputLinkDatabase: " pro'ducts ", inputLinkDirection: "both" });
  state.prompt.callback({ inputLinkDatabase: "a`b", inputLinkDirection: "one" });
  assert.deepEqual(calls.filter((c) => c.command.startsWith("CREATE")), [
    { url: "api/v1/command/orders", command: "CREATE DATABASE LINK TO `pro'ducts`" },
    { url: "api/v1/command/orders", command: "CREATE DATABASE LINK TO `a\\`b` UNIDIRECTIONAL" }
  ]);
});

test("a refused link is told, and one to no database is not asked for", () => {
  const { context, calls, state } = studio(() => ({ error: "refused" }));
  context.createDatabaseLink();
  state.prompt.callback({ inputLinkDatabase: "products", inputLinkDirection: "both" });
  assert.equal(calls.length, 1);
  assert.deepEqual(state.notified, ["refused"]);

  state.prompt.callback({ inputLinkDatabase: " ", inputLinkDirection: "both" });
  assert.equal(calls.length, 1);
});

test("a link is dropped after a confirmation, in the database it was listed for", () => {
  const { context, calls, state } = studio(() => ({ result: [] }));
  state.database = "other";
  context.dropDatabaseLink("orders", "pro<b>");
  assert.equal(calls.length, 0);
  assert.match(state.confirm.text, /pro&lt;b&gt;/);
  state.confirm.yes();
  assert.deepEqual(calls[0], { url: "api/v1/command/orders", command: "DROP DATABASE LINK TO `pro<b>`" });
});

test("the page has the tab, and the tab loads the links", () => {
  const html = read("database.html");
  for (const text of ['href="#tab-db-links"', 'id="tab-db-links"', 'id="dbLinksList"', 'data-on-click="createDatabaseLink"', 'data-on-click="loadDatabaseLinks"'])
    assert.ok(html.includes(text), text);
  assert.match(read("js/studio-database.js"), /"tab-db-links-sel"\) \{\s*loadDatabaseLinks\(\);/);
});
