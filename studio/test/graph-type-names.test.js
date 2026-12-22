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

// The graph view tagged every element with its type name as a Cytoscape class and styled the type with the selector
// `.<type name>`. A type name is free-form: a class list is split on spaces, and `.`, `:`, `[`, `#`, `>` and a quote are
// selector syntax, so the elements of a type named `My Type`, `a.b`, `T:1`, `T[3]` or `T>6` matched none of the rules of
// their type and were drawn in Cytoscape's default grey, whatever colour, size and label the type was given. Selecting all
// elements of a type wrote the name into a `[type = '...']` selector, which throws for a name with a quote, and dropped the
// selection of the elements it had just selected when they were selected already.
//
// These tests run the real graph code (assignStyles, selectGraphElementByType) against the real Cytoscape in headless mode.
// Run with:
//
//     node --test studio/test/graph-type-names.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");
const cytoscape = require("cytoscape");

const JS_DIR = path.join(__dirname, "..", "src", "main", "resources", "static", "js");
const widgetSrc = fs.readFileSync(path.join(JS_DIR, "studio-graph-widget.js"), "utf8");
const functionsSrc = fs.readFileSync(path.join(JS_DIR, "studio-graph-functions.js"), "utf8");
const utilsSrc = fs.readFileSync(path.join(JS_DIR, "studio-utils.js"), "utf8");

function extractFn(src, name) {
  const start = src.indexOf("function " + name + "(");
  if (start < 0) throw new Error("function not found: " + name);
  let i = src.indexOf("{", start);
  let depth = 1;
  i++;
  while (i < src.length && depth > 0) {
    const c = src[i];
    if (c === "{") depth++;
    else if (c === "}") depth--;
    i++;
  }
  if (depth !== 0) throw new Error("unbalanced braces while extracting " + name);
  return src.substring(start, i);
}

const TYPE_NAMES = ["Person", "My Type", "a.b", "T:1", "T#2", "T[3]", "T'4", '"q"', "T>6", "1T", "constructor", "physics-pinned", "t_Person", "a_20_b", "über", "中文", "a b", "a  b", ""];

const sandboxCode = [
  extractFn(utilsSrc, "ownProperty"),
  extractFn(widgetSrc, "getOrCreateStyleTypeAttrib"),
  extractFn(widgetSrc, "saveGraphTypeStyles"),
  extractFn(widgetSrc, "graphDefaultLabelPosition"),
  extractFn(widgetSrc, "assignStyles"),
].join("\n");

test("the class of a type is a plain token, and no two types share one", () => {
  assert.ok(widgetSrc.includes("function graphTypeClass("), "graphTypeClass is not defined");
  const sandbox = {};
  vm.runInNewContext(extractFn(widgetSrc, "graphTypeClass").replace("function graphTypeClass", "var graphTypeClass = function"), sandbox);
  const seen = new Map();
  for (const name of TYPE_NAMES) {
    const cls = sandbox.graphTypeClass(name);
    assert.match(cls, /^t_[A-Za-z0-9_-]*$/, "class of " + JSON.stringify(name));
    assert.ok(!seen.has(cls), JSON.stringify(name) + " and " + JSON.stringify(seen.get(cls)) + " share the class " + cls);
    seen.set(cls, name);
  }
  assert.notEqual(sandbox.graphTypeClass("physics-pinned"), "physics-pinned");
});

test("every type is drawn in its own colour, whatever its name", () => {
  const colors = ["#ff0000", "#00ff00", "#0000ff", "#ffff00", "#00ffff", "#ff00ff", "#800000", "#008000", "#000080", "#808000", "#008080", "#800080", "#111111", "#222222", "#333333", "#444444", "#555555", "#666666", "#777777"];
  const types = {};
  TYPE_NAMES.forEach((name, i) => {
    types[name] = { element: "v", shapeColor: colors[i % colors.length] };
  });
  const sandbox = { globalGraphSettings: { types: types }, globalStorageSave() {}, JSON: JSON, Object: Object, GRAPH_OUTSIDE_LABEL_WIDTH: 120 };
  const helper = widgetSrc.includes("function graphTypeClass(") ? extractFn(widgetSrc, "graphTypeClass") : "function graphTypeClass(t) { return t; }";
  vm.runInNewContext(helper + "\n" + sandboxCode, sandbox);

  const styles = vm.runInNewContext("assignStyles()", sandbox);
  const elements = TYPE_NAMES.map((name, i) => ({ data: { id: "n" + i, type: name, size: 25 }, classes: vm.runInNewContext("graphTypeClass(" + JSON.stringify(name) + ")", sandbox) }));
  const base = [{ selector: "node", style: { "background-color": "#999999" } }];
  const cy = cytoscape({ headless: true, styleEnabled: true, elements: elements, style: base.concat(JSON.parse(JSON.stringify(styles))) });

  const hex = (rgb) => "#" + rgb.match(/\d+/g).slice(0, 3).map((n) => Number(n).toString(16).padStart(2, "0")).join("");
  const wrong = [];
  TYPE_NAMES.forEach((name, i) => {
    const drawn = hex(cy.getElementById("n" + i).style("background-color"));
    if (drawn !== types[name].shapeColor) wrong.push(JSON.stringify(name) + " drawn " + drawn + ", expected " + types[name].shapeColor);
  });
  cy.destroy();
  assert.deepEqual(wrong, [], "types drawn in a colour that is not theirs");
});

test("select all of a type works for a name with a quote and keeps what was selected of that type", () => {
  const cy = cytoscape({
    headless: true,
    elements: [
      { data: { id: "a", type: "T'4" } },
      { data: { id: "b", type: "T'4" } },
      { data: { id: "c", type: "Other" } },
      { data: { id: "d", type: "My Type" } },
    ],
  });
  cy.getElementById("a").select();
  cy.getElementById("c").select();

  const sandbox = {
    globalCy: cy,
    globalGraphSettings: { cumulativeSelection: false },
    globalEnableElementPanel: true,
    displaySelectedNode() {},
  };
  vm.runInNewContext(extractFn(functionsSrc, "graphOperationInBatch") + "\n" + extractFn(functionsSrc, "selectGraphElementByType") + "\nselectGraphElementByType(\"T'4\");", sandbox);
  assert.deepEqual(cy.elements(":selected").map((e) => e.id()).sort(), ["a", "b"]);

  vm.runInNewContext("selectGraphElementByType('My Type');", sandbox);
  assert.deepEqual(cy.elements(":selected").map((e) => e.id()).sort(), ["d"]);
  cy.destroy();
});

test("a map keyed by a type name does not answer for a name that is a member of Object.prototype", () => {
  const sandbox = {};
  vm.runInNewContext(extractFn(utilsSrc, "ownProperty") + "\nvar styles = {}; var first = ownProperty(styles, 'constructor'); styles.constructor = 7; var second = ownProperty(styles, 'constructor');", sandbox);
  assert.equal(sandbox.first, undefined);
  assert.equal(sandbox.second, 7);
});
