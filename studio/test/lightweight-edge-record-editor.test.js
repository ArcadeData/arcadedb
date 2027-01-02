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

// Regression test for issue #14915: the graph now shows a lightweight edge under its element id
// (#<bucket>:-1/<out>/<in>), which no UPDATE or DELETE FROM can address, so its record editor offers no write.
// Run with:
//
//     node --test studio/test/lightweight-edge-record-editor.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const src = fs.readFileSync(path.join(__dirname, "..", "src", "main", "resources", "static", "js", "studio-record-editor.js"), "utf8");

function render(rid) {
  let html = null;
  const context = {
    escapeHtml: (s) => String(s),
    isLinkedRid: () => false,
    studioAction: (name) => " data-action='" + name + "'",
    renderGraphAppearanceSection: () => "",
    bindGraphAppearanceEvents: () => {},
    getRecordEditorTarget: () => "#target",
    $: () => ({ html: (h) => { html = h; } })
  };
  vm.createContext(context);
  vm.runInContext(src, context);
  // what the file itself defines is replaced after loading it
  context.globalRecordEditorState = { rid: rid, type: "R", properties: {}, source: "graph" };
  context.getRecordEditorTarget = () => "#target";
  context.renderGraphAppearanceSection = () => "";
  context.bindGraphAppearanceEvents = () => {};
  context.renderRecordEditorContent();
  return html;
}

test("a lightweight edge, shown under its element id, offers no Save, Delete or Add Property", () => {
  for (const rid of ["#4:-1/#1:0/#1:1", "#4:-1/#1:0/#1:1/1"]) {
    const html = render(rid);
    for (const action of ["saveRecordEditor", "deleteRecord", "addPropertyToRecord"])
      assert.ok(!html.includes("data-action='" + action + "'"), rid + " offers " + action);
  }
});

test("a record keeps Save, Delete and Add Property", () => {
  const html = render("#4:0");
  for (const action of ["saveRecordEditor", "deleteRecord", "addPropertyToRecord"])
    assert.ok(html.includes("data-action='" + action + "'"), "#4:0 lacks " + action);
});
