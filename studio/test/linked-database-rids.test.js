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

// Issue #15819: a record of a linked database has a RID of three numbers, #<link>:<bucket>:<position>. Studio declares that it reads them
// (the server refuses the answer otherwise), expands them in the graph, and shows them read-only.
// Run with:
//
//     node --test studio/test/linked-database-rids.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const JS = path.join(__dirname, "..", "src", "main", "resources", "static", "js");
const read = (name) => fs.readFileSync(path.join(JS, name), "utf8");

function load(names, globals) {
  const context = Object.assign({}, globals);
  vm.createContext(context);
  for (const name of names) vm.runInContext(read(name), context);
  return context;
}

function render(rid) {
  let html = null;
  const context = load(["studio-record-editor.js"], {
    escapeHtml: (s) => String(s),
    isLinkedRid: utils.isLinkedRid,
    studioAction: (name) => " data-action='" + name + "'",
    $: () => ({ html: (h) => { html = h; } })
  });
  context.getRecordEditorTarget = () => "#target";
  context.renderGraphAppearanceSection = () => "";
  context.bindGraphAppearanceEvents = () => {};
  context.globalRecordEditorState = { rid: rid, type: "Product", properties: { name: "bike" }, source: "graph" };
  context.renderRecordEditorContent();
  return html;
}

let prefilter = null;
const jquery = Object.assign(() => ({ ready: () => {}, on: () => {} }), {
  ajaxSetup: () => {},
  ajaxPrefilter: (f) => { prefilter = f; }
});
const source = read("studio-utils.js");
const start = source.indexOf("function declareLinkedRids(");
assert.ok(start > 0, "studio-utils.js no longer declares the linked RIDs");
const utils = { $: jquery };
vm.createContext(utils);
vm.runInContext(source.substring(start), utils);

test("every request to the server declares that Studio reads linked RIDs, one to another site does not", () => {
  const sent = (options) => {
    const headers = {};
    prefilter(options, options, { setRequestHeader: (name, value) => { headers[name] = value; } });
    return headers;
  };
  assert.deepEqual(sent({ crossDomain: false }), { "X-ArcadeDB-Linked-RIDs": "true" });
  assert.deepEqual(sent({ crossDomain: true }), {});
});

test("a RID of three numbers is a linked one", () => {
  for (const rid of ["#1:12:0", "#255:12:1000000", "#1:12:-1/#1:3:0/#1:3:1"]) assert.ok(utils.isLinkedRid(rid), rid);
  for (const rid of ["#12:0", "#12:-1/#1:0/#1:1", "", null]) assert.ok(!utils.isLinkedRid(rid), String(rid));
});

test("a linked vertex can be expanded, and nothing but a RID gets in the command", () => {
  const widget = load(["studio-graph-widget.js"], { $: jquery, jQuery: jquery, document: {}, window: {} });
  assert.equal(widget.neighborExpansionCommand("out", "#1:12:0", ["Has"], 10).command, "select expand( outE(:t0) ) from #1:12:0 limit 10");
  assert.ok(widget.edgeTypeCountsCommand("in", "#1:12:0").includes("from #1:12:0)"));
  for (const rid of ["#1:12:0:4", "#1:12:", "#1:12:0; delete from V", "#1:12:-1"]) assert.equal(widget.sqlRid(rid), null, rid);
});

test("a linked record is shown read-only", () => {
  const html = render("#1:12:0");
  for (const action of ["saveRecordEditor", "deleteRecord", "addPropertyToRecord", "deletePropertyFromRecord"])
    assert.ok(!html.includes("data-action='" + action + "'"), "offers " + action);
  assert.match(html, /data-prop='name' value='bike' disabled/);
  assert.match(html, /linked database/);

  const local = render("#12:0");
  assert.match(local, /data-prop='name' value='bike' \/>/);
  assert.ok(local.includes("data-action='saveRecordEditor'") && local.includes("data-action='deletePropertyFromRecord'"));
  assert.doesNotMatch(local, /linked database/);
});
