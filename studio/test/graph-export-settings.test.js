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

// Graph > Export > Settings did nothing: exportSettings() filled the #popup modal and then called $("#popup").modal()
// with no argument. Bootstrap 5's jQuery plugin only builds the Modal instance for a bare call; Bootstrap 4 showed it
// (its default was show: true), Bootstrap 5 dropped that option, so the dialog stayed display:none. Import > Settings
// already passed "show".
//
// Run with:
//
//     node --test studio/test/graph-export-settings.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const JS = path.join(__dirname, "..", "src", "main", "resources", "static", "js");
const graphSrc = fs.readFileSync(path.join(JS, "studio-graph.js"), "utf8");
const widgetSrc = fs.readFileSync(path.join(JS, "studio-graph-widget.js"), "utf8");

function extractFn(src, name) {
  const start = src.indexOf("function " + name + "(");
  if (start < 0) throw new Error("function not found: " + name);
  let i = src.indexOf("{", start) + 1;
  let depth = 1;
  while (i < src.length && depth > 0) {
    const c = src[i++];
    if (c === "{") depth++;
    else if (c === "}") depth--;
  }
  return src.substring(start, i);
}

// Minimal jQuery double: records the modal() calls per selector, keeps the click handlers and serves the text of
// #importContent.
function newJQuery(modalCalls, clickHandlers, importText) {
  return function (selector) {
    const wrapper = {
      html() {
        return wrapper;
      },
      text() {
        return wrapper;
      },
      val() {
        return selector === "#importContent" ? importText : "";
      },
      on(event, handler) {
        if (event === "click") clickHandlers[selector] = handler;
        return wrapper;
      },
      off() {
        return wrapper;
      },
      focus() {
        return wrapper;
      },
      modal(...args) {
        modalCalls.push({ selector, args });
        return wrapper;
      },
    };
    return wrapper;
  };
}

test("Export > Settings shows the #popup modal", () => {
  const modalCalls = [];
  const factory = new Function("$", "globalGraphSettings", "copyTextToClipboard", "globalNotify", "saveAs", "Blob", extractFn(graphSrc, "exportSettings") + "; return exportSettings;");
  const exportSettings = factory(newJQuery(modalCalls, {}, ""), { types: {} }, async () => {}, () => {}, () => {}, Blob);

  exportSettings();

  // Bootstrap 5 shows a modal only for modal("show") (or modal(config) followed by show()); a bare modal() just builds it.
  assert.deepEqual(modalCalls, [{ selector: "#popup", args: ["show"] }]);
});

// renderGraph() starts with loadGraphTypeStyles(), which copies every saved attribute over globalGraphSettings. Import >
// Settings and Import > Graph (JSON) replaced globalGraphSettings without saving it, so the styles saved before the import
// won back, attribute by attribute, and only the attributes the saved style lacked survived: Record came back half the file,
// half the old style.
//
// Returns the import dialog opener (importSettings / importGraph), the click handlers it registers and the state renderGraph
// leaves behind.
function newImportHarness(importText) {
  const store = {};
  const clickHandlers = {};
  const state = { settings: { types: {} }, rendered: null };

  const factory = new Function(
    "$",
    "document",
    "FileReader",
    "globalStorageSave",
    "globalStorageLoad",
    "physicsSettings",
    "physicsLoadSettings",
    "state",
    [
      "var globalGraphSettings = state.settings;",
      "var globalResultset = null;",
      extractFn(graphSrc, "applyImportedGraphSettings"),
      extractFn(graphSrc, "importSettings"),
      extractFn(graphSrc, "importGraph"),
      extractFn(widgetSrc, "saveGraphTypeStyles"),
      extractFn(widgetSrc, "saveGraphGlobalSettings"),
      extractFn(widgetSrc, "loadGraphTypeStyles"),
      "function renderGraph() { loadGraphTypeStyles(); state.rendered = globalGraphSettings; }",
      "return { importSettings, importGraph };",
    ].join("\n"),
  );
  const dialogs = factory(
    newJQuery([], clickHandlers, importText),
    { getElementById: () => ({ addEventListener() {} }) },
    function () {},
    (key, value) => (store[key] = value),
    (key, fallback) => (key in store ? store[key] : fallback),
    () => ({}),
    () => {},
    state,
  );

  // What the user customised before: the old orange, which the imported file replaces.
  store.graphTypeStyles = JSON.stringify({ Record: { element: "v", shapeColor: "orange", labelText: "name" } });
  return { dialogs, clickHandlers, state };
}

test("Import > Settings wins over the styles saved before the import", () => {
  const imported = { graphSpacing: 50, nodeSize: 25, types: { Record: { element: "v", shapeColor: "#d1c9c0", borderSize: 4 } } };
  const { dialogs, clickHandlers, state } = newImportHarness(JSON.stringify(imported));

  dialogs.importSettings();
  clickHandlers["#importSettings"]();

  assert.equal(state.rendered.types.Record.shapeColor, "#d1c9c0");
  assert.equal(state.rendered.types.Record.borderSize, 4);
  // The file replaces the saved styles, it is not merged into them.
  assert.equal(state.rendered.types.Record.labelText, undefined);
});

test("Import > Graph (JSON) settings win over the styles saved before the import", () => {
  const exported = { vertices: [], edges: [], settings: { graphSpacing: 50, types: { Record: { element: "v", shapeColor: "#d1c9c0" } } } };
  const { dialogs, clickHandlers, state } = newImportHarness(JSON.stringify(exported));

  dialogs.importGraph("json");
  clickHandlers["#importGraph"]();

  assert.equal(state.rendered.types.Record.shapeColor, "#d1c9c0");
  assert.equal(state.rendered.types.Record.labelText, undefined);
});

test("Import > Settings accepts a file without types", () => {
  const { dialogs, clickHandlers, state } = newImportHarness(JSON.stringify({ graphSpacing: 50 }));

  dialogs.importSettings();
  clickHandlers["#importSettings"]();

  // Saving the types of such a file as undefined would leave getOrCreateStyleTypeAttrib() without a types map.
  assert.deepEqual(state.rendered.types, {});
});
