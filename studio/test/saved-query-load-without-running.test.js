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

// Regression test for issue #7049: clicking a saved query in the Studio sidebar loaded it into the editor AND ran
// it straight away, so a query the user only wanted to tweak first (a DELETE, a heavy scan, a parameter to change)
// was executed before they could touch it. A click now only loads the query; running it is an explicit action,
// either the editor's Run button or the play button on the saved entry itself.
//
// Run with:
//
//     node --test studio/test/saved-query-load-without-running.test.js

const { test, beforeEach } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const STATIC_DIR = path.join(__dirname, "..", "src", "main", "resources", "static", "js");
const src = fs.readFileSync(path.join(STATIC_DIR, "studio-database.js"), "utf8");
const utilsSrc = fs.readFileSync(path.join(STATIC_DIR, "studio-utils.js"), "utf8");

function extractFn(source, name) {
  const start = source.indexOf("function " + name + "(");
  if (start < 0) throw new Error("function not found: " + name);
  let i = source.indexOf("{", start);
  let depth = 1;
  i++;
  while (i < source.length && depth > 0) {
    const c = source[i];
    if (c === "{") depth++;
    else if (c === "}") depth--;
    i++;
  }
  return source.substring(start, i);
}

// --- Browser stubs -------------------------------------------------------------------------------------------------

let storedQueries;
let languageValue;
let panelHtml;
let executed;
let activatedTab;
let editor;

function globalStorageLoad(key) {
  return key === "database.saved.queries" ? JSON.stringify(storedQueries) : null;
}

function globalStorageSave() {}

let historyEntries;

function getQueryHistory() {
  return historyEntries;
}

function getEditorMode() {
  return "mode-for-" + languageValue;
}

// THE INDEX SEARCH FORM (studio-vector.js) IS NOT UNDER TEST HERE: ONLY ORDINARY QUERY LANGUAGES ARE LOADED
function vecLanguageChanged() {}

// THE QUERY TABS (studio-query.js) ARE COVERED BY query-tabs.test.js: HERE THEY ONLY HEAR THAT THE TEXT WAS LOADED
let markedClean = 0;
function queryTabMarkClean() {
  markedClean++;
}

function vecModeForLanguage() {
  return null;
}

function chartLanguageChanged() {}

function chartIsPromQL() {
  return false;
}

function globalActivateTab(tab) {
  activatedTab = tab;
}

// executeCommand clears the result and refreshes the state of the "Add to graph" button, which a stub has nothing to say about
function updateGraphAppendButton() {}

// THE REAL executeCommand IS EVALUATED BELOW. IT READS THE DATABASE RIGHT AFTER LOADING THE LANGUAGE AND THE QUERY, AND
// RETURNS WHEN THERE IS NONE: RECORDING WHAT IS LOADED AT THAT POINT CAPTURES "IT WAS ASKED TO RUN THIS" WITHOUT STUBBING
// THE WHOLE AJAX PIPELINE BEHIND IT
function getCurrentDatabase() {
  executed.push({ language: languageValue, query: editor.value });
  return "";
}

function $(selector) {
  if (selector === "#inputLanguage")
    return {
      val: function (v) {
        if (v === undefined) return languageValue;
        languageValue = v;
        return this;
      },
    };
  if (selector === "#sidebarPanelSaved")
    return {
      html: function (h) {
        panelHtml = h;
      },
    };
  throw new Error("unexpected selector in test: " + selector);
}

eval(extractFn(utilsSrc, "escapeHtml"));
eval(fs.readFileSync(path.join(STATIC_DIR, "studio-actions.js"), "utf8"));
eval(extractFn(src, "setEditorLanguage"));
eval(extractFn(src, "getSavedQueries"));
eval(extractFn(src, "populateSavedQueriesPanel"));
eval(extractFn(src, "loadSavedQuery"));
eval(extractFn(src, "executeSavedQuery"));
eval(extractFn(src, "loadHistoryEntry"));
eval(extractFn(src, "executeCommand"));

beforeEach(() => {
  storedQueries = [
    { name: "Wipe logs", l: "sql", c: "DELETE FROM Log", d: "db" },
    { name: "Friends", l: "cypher", c: "MATCH (a)-[:FRIEND]->(b) RETURN b", d: "db" },
  ];
  historyEntries = [
    { l: "sql", c: "SELECT FROM Person", d: "db" },
    { l: "gremlin", c: "g.V().limit(3)", d: "db" },
  ];
  languageValue = "sql";
  panelHtml = null;
  executed = [];
  activatedTab = null;
  editor = {
    value: "",
    mode: null,
    focused: false,
    setValue: function (v) {
      this.value = v;
    },
    getValue: function () {
      return this.value;
    },
    setOption: function (name, v) {
      if (name === "mode") this.mode = v;
    },
    focus: function () {
      this.focused = true;
    },
  };
});

test("loading a saved query puts it in the editor without running it", () => {
  loadSavedQuery(0);
  assert.equal(editor.value, "DELETE FROM Log");
  assert.equal(executed.length, 0, "a click on a saved query must not execute it");
  assert.equal(activatedTab, "tab-query");
  assert.equal(editor.focused, true, "the editor gets the focus so the user can start editing right away");
});

test("loading a saved query switches the language and the editor's syntax mode to the query's own", () => {
  loadSavedQuery(1);
  assert.equal(languageValue, "cypher");
  assert.equal(editor.mode, "mode-for-cypher", "a cypher query must not stay highlighted as SQL");
  assert.equal(editor.value, "MATCH (a)-[:FRIEND]->(b) RETURN b");
});

test("loading a stale index leaves the editor untouched", () => {
  editor.value = "SELECT 1";
  loadSavedQuery(5);
  assert.equal(editor.value, "SELECT 1");
  assert.equal(languageValue, "sql");
  assert.equal(executed.length, 0);
});

test("a click on a saved entry loads it, and only the explicit run button executes it", () => {
  populateSavedQueriesPanel();
  // THE HANDLERS ARE data-on-click ATTRIBUTES DISPATCHED BY js/studio-actions.js (ISSUE #9681: NO INLINE onclick)
  const entryClick = /class='saved-query-entry'[^>]* data-on-click="([^"]*)" data-args="([^"]*)"/.exec(panelHtml);
  assert.ok(entryClick, "the saved entry must still be clickable");
  assert.equal(entryClick[1], "loadSavedQuery");
  assert.equal(entryClick[2], "[0]");
  assert.ok(!/class='saved-query-entry'[^>]*executeSavedQuery/.test(panelHtml), "the entry's own click must not run the query");

  const runClick = /class='saved-query-run'[^>]* data-on-click="([^"]*)" data-args="([^"]*)"( data-stop-propagation)?/.exec(panelHtml);
  assert.ok(runClick, "each saved entry offers an explicit run button");
  assert.equal(runClick[1], "executeSavedQuery");
  assert.equal(runClick[2], "[0]");
  assert.ok(runClick[3], "the run button must not also bubble into the load click");
});

test("the explicit run button still executes the saved query with its own language", () => {
  executeSavedQuery(1);
  assert.deepEqual(executed, [{ language: "cypher", query: "MATCH (a)-[:FRIEND]->(b) RETURN b" }]);
});

test("running a saved query from its play button also switches the editor's syntax mode", () => {
  executeSavedQuery(1);
  assert.equal(editor.mode, "mode-for-cypher", "the dropdown says cypher, so the highlighting must follow");
});

test("a caller forcing a language through executeCommand also switches the editor's syntax mode", () => {
  languageValue = "cypher";
  editor.mode = "mode-for-cypher";
  executeCommand("sql", "select from Person");
  assert.equal(languageValue, "sql");
  assert.equal(editor.mode, "mode-for-sql", "the type sidebar actions force SQL, so the highlighting must follow");
});

test("running the editor content with no forced language leaves the syntax mode alone", () => {
  languageValue = "cypher";
  editor.mode = "mode-for-cypher";
  editor.value = "MATCH (n) RETURN n";
  editor.getSelection = function () {
    return "";
  };
  executeCommand();
  assert.equal(editor.mode, "mode-for-cypher");
});

test("running a stale index executes nothing", () => {
  executeSavedQuery(5);
  assert.equal(executed.length, 0);
  assert.equal(editor.mode, null);
});

test("loading a history entry also switches the editor's syntax mode to the entry's language", () => {
  loadHistoryEntry(1);
  assert.equal(languageValue, "gremlin");
  assert.equal(editor.mode, "mode-for-gremlin", "a gremlin history entry must not stay highlighted as SQL");
  assert.equal(editor.value, "g.V().limit(3)");
  assert.equal(executed.length, 0);
});
