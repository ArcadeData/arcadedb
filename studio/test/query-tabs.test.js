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

// Named query tabs: each tab keeps its own draft, language, result and canvas, and a response belongs to the tab that
// asked for it.
//
// The rules that must hold whatever the DOM does are in plain functions over a state object, and these tests drive
// them directly:
//  - what a tab is called, which tab takes over when one closes, and that ids only grow (a closed tab's id is never
//    handed to a new one, so a late answer can never be mistaken for the answer of its successor);
//  - the owner of a response: a response is applied only while its tab still exists in the same session and the run
//    that asked is still the tab's latest run. A closed tab, a superseded run and a session that ended since all
//    mean "ignore";
//  - closing a tab with an unsaved draft asks first, and answering "no" changes nothing;
//  - a new session (login, logout, another database) drops every tab and result and starts again from "Query 1".
//
// What the browser does with them (swapping the CodeMirror document, rebuilding the table and the chart, keeping each
// canvas) is exercised in Studio itself.
//
// Run with:
//
//     node --test studio/test/query-tabs.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const SRC = fs.readFileSync(path.join(__dirname, "..", "src", "main", "resources", "static", "js", "studio-query.js"), "utf8");

function extractFn(name) {
  const start = SRC.indexOf("function " + name + "(");
  if (start < 0) throw new Error("function not found in studio-query.js: " + name);
  let i = SRC.indexOf("{", start);
  let depth = 1;
  i++;
  while (i < SRC.length && depth > 0) {
    const c = SRC[i];
    if (c === "{") depth++;
    else if (c === "}") depth--;
    i++;
  }
  return SRC.substring(start, i);
}

const QUERY_TAB_NAME_MAX = Number(/^var QUERY_TAB_NAME_MAX = (\d+);$/m.exec(SRC)[1]);
for (const name of [
  "queryTabsCreateState",
  "queryTabNew",
  "queryTabsAdd",
  "queryTabName",
  "queryTabIsDirty",
  "queryTabsRemove",
  "queryTabsReset",
  "queryRunBegin",
  "queryRunOwner",
  "queryRunEnd",
  "queryTabsClose",
  "queryTabsSwitchDatabase",
])
  eval(extractFn(name));

/** The part of a CodeMirror document the tab model uses: its text, and a generation that moves with every edit. */
function fakeDoc(text) {
  const doc = {
    text: text || "",
    generation: 1,
    edit(next) {
      doc.text = next;
      doc.generation++;
    },
    changeGeneration() {
      doc.clean = doc.generation;
      return doc.generation;
    },
    isClean(generation) {
      return generation === doc.generation;
    },
  };
  return doc;
}
const makeDoc = () => fakeDoc("");

function stateWith(count) {
  const state = queryTabsCreateState();
  for (let i = 0; i < count; i++) queryTabsAdd(state, makeDoc);
  state.activeId = state.order[0];
  return state;
}

// ----- naming and ids -----

test("the first tab is Query 1 and ids only grow, even across closes", () => {
  const state = stateWith(3);
  assert.deepEqual(
    state.order.map((id) => state.byId[id].name),
    ["Query 1", "Query 2", "Query 3"]
  );

  queryTabsRemove(state, 3);
  queryTabsRemove(state, 2);
  const next = queryTabsAdd(state, makeDoc);

  assert.equal(next.id, 4, "a closed tab's id is never reused");
  assert.equal(next.name, "Query 4");
});

test("a typed name is trimmed and an empty one keeps the old name", () => {
  assert.equal(queryTabName("  Kissimmee sources  ", "Query 1"), "Kissimmee sources");
  for (const blank of ["", "   ", "\t\n", null, undefined]) assert.equal(queryTabName(blank, "Query 1"), "Query 1", JSON.stringify(blank));
});

test("a name is cut to the length the strip can show", () => {
  const long = "x".repeat(QUERY_TAB_NAME_MAX + 40);
  assert.equal(queryTabName(long, "Query 1").length, QUERY_TAB_NAME_MAX);
});

// ----- closing -----

test("closing a tab hands over to its right neighbour, else its left, else nothing", () => {
  const state = stateWith(3);

  assert.equal(queryTabsRemove(state, 2).successor, 3, "the neighbour to the right");
  assert.equal(queryTabsRemove(state, 3).successor, 1, "no right neighbour: the one to the left");
  assert.equal(queryTabsRemove(state, 1).successor, null, "the last tab has no successor");
  assert.deepEqual(state.order, []);
});

test("removing a tab returns it so its resources can be released", () => {
  const state = stateWith(2);
  const removed = queryTabsRemove(state, 1).removed;
  assert.equal(removed.id, 1);
  assert.equal(state.byId[1], undefined);
  assert.equal(queryTabsRemove(state, 99), null, "an id that is not a tab removes nothing");
});

test("a tab is dirty from its first edit until it is run or saved, which marks it clean", () => {
  const state = stateWith(1);
  const tab = state.byId[1];
  assert.equal(queryTabIsDirty(tab), false, "a blank tab is not a draft");

  tab.doc.edit("select from Entity");
  assert.equal(queryTabIsDirty(tab), true);

  tab.cleanGeneration = tab.doc.changeGeneration(true);
  assert.equal(queryTabIsDirty(tab), false);

  tab.doc.edit("select from Entity where name = 'Kissimmee'");
  assert.equal(queryTabIsDirty(tab), true, "an edit after the run is an unrun edit again");
});

function hooks(log, answer) {
  return {
    confirmDiscard: (tab, proceed) => {
      log.push("ask:" + tab.name);
      if (answer) proceed();
    },
    dispose: (tab) => log.push("dispose:" + tab.name),
    activate: (id) => log.push("activate:" + id),
    createBlank: () => log.push("blank"),
  };
}

test("closing a clean tab asks nothing, releases it and activates its neighbour", () => {
  const state = stateWith(2);
  const log = [];

  queryTabsClose(state, 1, hooks(log, true));

  assert.deepEqual(log, ["dispose:Query 1", "activate:2"]);
  assert.deepEqual(state.order, [2]);
});

test("closing a tab with an unsaved draft asks first, and no changes nothing", () => {
  const state = stateWith(2);
  state.byId[1].doc.edit("an unrun edit");
  const log = [];

  queryTabsClose(state, 1, hooks(log, false));

  assert.deepEqual(log, ["ask:Query 1"]);
  assert.deepEqual(state.order, [1, 2]);
  assert.equal(state.byId[1].doc.text, "an unrun edit", "the draft is still there");
});

test("confirming discards the draft", () => {
  const state = stateWith(2);
  state.byId[1].doc.edit("an unrun edit");
  const log = [];

  queryTabsClose(state, 1, hooks(log, true));

  assert.deepEqual(log, ["ask:Query 1", "dispose:Query 1", "activate:2"]);
  assert.deepEqual(state.order, [2]);
});

test("closing the last tab leaves a blank one instead of nothing", () => {
  const state = stateWith(1);
  const log = [];

  queryTabsClose(state, 1, hooks(log, true));

  assert.deepEqual(log, ["dispose:Query 1", "blank"]);
  assert.deepEqual(state.order, []);
});

test("closing a tab that is not the active one leaves the active one alone", () => {
  const state = stateWith(3);
  state.activeId = 2;
  const log = [];

  queryTabsClose(state, 3, hooks(log, true));

  assert.deepEqual(log, ["dispose:Query 3"], "no activation: the active tab did not change");
  assert.equal(state.activeId, 2);
});

// ----- who owns a response -----

test("a response is applied to the tab that asked, whichever tab is showing", () => {
  const state = stateWith(2);
  const run = queryRunBegin(state, 1);
  state.activeId = 2; // the user moved on while the query ran

  assert.equal(queryRunOwner(state, run), state.byId[1]);
  assert.equal(state.byId[2].running, false, "running the first tab did not mark the second");
  assert.equal(state.byId[1].running, true);
});

test("a late response for a tab that has been closed is ignored", () => {
  const state = stateWith(2);
  const run = queryRunBegin(state, 1);
  queryTabsRemove(state, 1);

  assert.equal(queryRunOwner(state, run), null);
  assert.equal(queryRunEnd(state, run), null);
});

test("a superseded run is ignored: only the latest run of a tab may deliver", () => {
  const state = stateWith(1);
  const first = queryRunBegin(state, 1);
  const second = queryRunBegin(state, 1);

  assert.equal(queryRunOwner(state, first), null);
  assert.equal(queryRunEnd(state, first), null, "the old run finishing must not stop the newer run's spinner");
  assert.equal(state.byId[1].running, true);
  assert.equal(queryRunOwner(state, second), state.byId[1]);
  assert.equal(queryRunEnd(state, second), state.byId[1]);
  assert.equal(state.byId[1].running, false);
});

test("a run of a closed tab never delivers into the tab that got its id's neighbour", () => {
  const state = stateWith(2);
  const run = queryRunBegin(state, 2);
  queryTabsRemove(state, 2);
  queryTabsAdd(state, makeDoc); // a new tab: id 3, not 2

  assert.equal(queryRunOwner(state, run), null);
});

test("an error response is owned the same way as a success", () => {
  const state = stateWith(2);
  const run = queryRunBegin(state, 1);
  // the owner is looked up the same way for the error path
  assert.equal(queryRunOwner(state, run).id, 1);
  queryTabsRemove(state, 1);
  assert.equal(queryRunOwner(state, run), null, "a late error from a closed tab must not raise anything in another tab");
});

test("a tab that is not there cannot start a run", () => {
  const state = stateWith(1);
  assert.equal(queryRunBegin(state, 99), null);
});

// ----- sessions -----

test("a new session drops every tab and result, ends every run and starts again from Query 1", () => {
  const state = stateWith(3);
  state.byId[2].result = { records: [{ name: "Kissimmee" }] };
  const run = queryRunBegin(state, 2);
  const disposed = [];

  const dropped = queryTabsReset(state, "other");
  dropped.forEach((tab) => disposed.push(tab.id));

  assert.deepEqual(disposed.sort(), [1, 2, 3], "every tab is handed back so its canvas and timers can be released");
  assert.deepEqual(state.order, []);
  assert.equal(state.database, "other");
  assert.equal(queryRunOwner(state, run), null, "the answer of the old session is ignored");

  const fresh = queryTabsAdd(state, makeDoc);
  assert.equal(fresh.name, "Query 1");
  assert.equal(queryRunOwner(state, run), null, "even though a tab with the same id exists again");
});

test("a response from before a reset cannot land in the same-numbered tab of the next session", () => {
  const state = stateWith(1);
  const stale = queryRunBegin(state, 1);
  queryTabsReset(state, "db");
  const fresh = queryTabsAdd(state, makeDoc);
  const freshRun = queryRunBegin(state, fresh.id);

  assert.equal(stale.tabId, freshRun.tabId, "same id on purpose");
  assert.equal(queryRunOwner(state, stale), null);
  assert.equal(queryRunOwner(state, freshRun), fresh);
});

// ----- another database -----

function switchHooks(log, answer) {
  return {
    confirmDiscard: (names, proceed, cancel) => {
      log.push("ask:" + names.join("+"));
      if (answer) proceed();
      else cancel();
    },
    reset: () => log.push("reset"),
    revert: (previous) => log.push("revert:" + previous),
  };
}

test("another database with nothing unsaved resets without asking", () => {
  const state = stateWith(2);
  state.database = "finder";
  const log = [];

  queryTabsSwitchDatabase(state, "other", switchHooks(log, true));

  assert.deepEqual(log, ["reset"]);
});

test("another database asks first when a tab holds a draft, naming the tabs", () => {
  const state = stateWith(3);
  state.database = "finder";
  state.byId[1].name = "Kissimmee sources";
  state.byId[1].doc.edit("an unrun edit");
  state.byId[3].doc.edit("another one");
  const log = [];

  queryTabsSwitchDatabase(state, "other", switchHooks(log, true));

  assert.deepEqual(log, ["ask:Kissimmee sources+Query 3", "reset"]);
});

test("answering no puts the old database back and leaves every tab as it was", () => {
  const state = stateWith(2);
  state.database = "finder";
  state.byId[2].doc.edit("my draft");
  const log = [];

  queryTabsSwitchDatabase(state, "other", switchHooks(log, false));

  assert.deepEqual(log, ["ask:Query 2", "revert:finder"]);
  assert.deepEqual(state.order, [1, 2], "no tab was dropped");
  assert.equal(state.byId[2].doc.text, "my draft");
  assert.equal(state.database, "finder");
});

test("picking the open database again, or none, does nothing", () => {
  const state = stateWith(2);
  state.database = "finder";
  state.byId[1].doc.edit("a draft");
  const log = [];

  queryTabsSwitchDatabase(state, "finder", switchHooks(log, true));
  queryTabsSwitchDatabase(state, "", switchHooks(log, true));
  queryTabsSwitchDatabase(state, null, switchHooks(log, true));

  assert.deepEqual(log, []);
});

test("the first database picked after the tabs opened with none is adopted, not a switch", () => {
  const state = stateWith(1);
  state.byId[1].doc.edit("typed before a database was chosen");
  const log = [];

  queryTabsSwitchDatabase(state, "finder", switchHooks(log, true));

  assert.deepEqual(log, []);
  assert.equal(state.database, "finder");
  assert.equal(state.byId[1].doc.text, "typed before a database was chosen");
});
