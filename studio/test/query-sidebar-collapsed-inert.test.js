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

// On a narrow screen the query side panel starts collapsed (#15364). Collapsed only clips the panel to zero width, so its
// refresh button and filter field stayed in the tab order: a keyboard user tabbing from the Settings icon landed in a control
// that cannot be seen. A collapsed panel is also inert, whichever way it got collapsed (default, saved choice, icon click).
//
// @author Luca Garulli (l.garulli@arcadedata.com)
//
// Run with:
//
//     node --test studio/test/query-sidebar-collapsed-inert.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const JS = path.join(__dirname, "..", "src", "main", "resources", "static", "js");
const src = fs.readFileSync(path.join(JS, "studio-database.js"), "utf8");

function extractFn(source, name) {
  const start = source.indexOf("function " + name + "(");
  if (start < 0) throw new Error("function not found: " + name);
  let i = source.indexOf("{", start) + 1;
  let depth = 1;
  while (i < source.length && depth > 0) {
    const c = source[i++];
    if (c === "{") depth++;
    else if (c === "}") depth--;
  }
  return source.substring(start, i);
}

// The panel as a jQuery double: its class and its inert property, and the value the browser has saved for it.
function newPanel(saved, narrow) {
  const state = { collapsed: false, inert: false, saved };
  const $ = () => {
    const wrapper = {
      hasClass: () => state.collapsed,
      toggleClass(name, on) {
        assert.equal(name, "collapsed");
        state.collapsed = on;
        return wrapper;
      },
      prop(name, value) {
        assert.equal(name, "inert");
        state.inert = value;
        return wrapper;
      },
    };
    return wrapper;
  };
  const factory = new Function(
    "$",
    "globalStorageLoad",
    "globalStorageSave",
    "window",
    "state",
    [
      "var sidebarPanelsLoaded = {}; var activeSidebarPanel = 'overview'; var editor = null;",
      extractFn(src, "initSidebarPanels"),
      extractFn(src, "applySidebarCollapsed"),
      extractFn(src, "toggleSidebarCollapsed"),
      "return { initSidebarPanels, toggleSidebarCollapsed };",
    ].join("\n"),
  );
  const panel = factory(
    $,
    () => state.saved,
    (key, value) => (state.saved = String(value)),
    { matchMedia: () => ({ matches: narrow }) },
    state,
  );
  return { panel, state };
}

test("a narrow screen with no saved choice starts collapsed and inert", () => {
  const { panel, state } = newPanel(null, true);
  panel.initSidebarPanels();
  assert.deepEqual([state.collapsed, state.inert], [true, true]);
});

test("a wide screen with no saved choice starts open and reachable", () => {
  const { panel, state } = newPanel(null, false);
  panel.initSidebarPanels();
  assert.deepEqual([state.collapsed, state.inert], [false, false]);
});

test("a saved choice wins over the width, in both directions", () => {
  const collapsed = newPanel("true", false);
  collapsed.panel.initSidebarPanels();
  assert.deepEqual([collapsed.state.collapsed, collapsed.state.inert], [true, true]);

  const open = newPanel("false", true);
  open.panel.initSidebarPanels();
  assert.deepEqual([open.state.collapsed, open.state.inert], [false, false]);
});

test("the icon toggles the panel and its inert state together", () => {
  const { panel, state } = newPanel(null, true);
  panel.initSidebarPanels();

  panel.toggleSidebarCollapsed();
  assert.deepEqual([state.collapsed, state.inert], [false, false]);
  panel.toggleSidebarCollapsed();
  assert.deepEqual([state.collapsed, state.inert], [true, true]);
});
