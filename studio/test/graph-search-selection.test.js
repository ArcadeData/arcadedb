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

// The graph view's search box and "Select neighbours" select what they find and then, unless the cumulative selection is on,
// unselect what was selected before. They unselected after selecting, from the list of what was selected before the call, so
// an element that was selected already AND is a match (or a neighbour) ended up unselected: select Alice, search "Alice", and
// nothing is selected. The search also asked the graph for its list of elements again at every step of its loop, which made it
// quadratic: about 2 seconds for a graph of 8000 elements under node, 0.26 seconds for 4000 in the browser.
//
// The real searchInGraph() and selectNeighbors() run here against the real Cytoscape in headless mode. Run with:
//
//     node --test studio/test/graph-search-selection.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");
const cytoscape = require("cytoscape");

const JS_DIR = path.join(__dirname, "..", "src", "main", "resources", "static", "js");
const functionsSrc = fs.readFileSync(path.join(JS_DIR, "studio-graph-functions.js"), "utf8");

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

const code = ["graphOperationInBatch", "searchInGraph", "selectNeighbors"].map((name) => extractFn(functionsSrc, name)).join("\n");

function graph(elements, cumulative) {
  const cy = cytoscape({ headless: true, elements: elements });
  let elementsCalls = 0;
  // counts how often the code asks the graph for its element list
  const counted = new Proxy(cy, {
    get(target, key) {
      if (key === "elements") {
        return function () {
          elementsCalls++;
          return target.elements.apply(target, arguments);
        };
      }
      const value = target[key];
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
  let query = "";
  const sandbox = {
    globalCy: counted,
    $: () => ({ val: () => ({ trim: () => query }) }),
    globalGraphSettings: { cumulativeSelection: !!cumulative },
    globalEnableElementPanel: true,
    displaySelectedNode() {},
    graphFilterIsHidden: () => false,
  };
  vm.runInNewContext(code, sandbox);
  return {
    cy: cy,
    search(text) {
      query = text;
      vm.runInNewContext("searchInGraph()", sandbox);
    },
    neighbours(depth) {
      vm.runInNewContext("selectNeighbors(" + depth + ")", sandbox);
    },
    selected: () => cy.elements(":selected").map((e) => e.id()).sort(),
    elementsCalls: () => elementsCalls,
  };
}

const PEOPLE = [
  { data: { id: "#1:0", label: "Alice", type: "Person", properties: { name: "Alice", city: "Rome" } } },
  { data: { id: "#1:1", label: "Bob", type: "Person", properties: { name: "Bob", city: "Oslo" } } },
  { data: { id: "#2:0", label: "", type: "City", properties: { name: "Rome" } } },
  { data: { id: "#9:0", source: "#1:0", target: "#1:1", type: "Knows", properties: { since: 2020 } } },
];

test("a match that was selected already stays selected", () => {
  const g = graph(PEOPLE);
  g.cy.getElementById("#1:0").select();
  g.search("Alice");
  assert.deepEqual(g.selected(), ["#1:0"]);
  g.cy.destroy();
});

test("what was selected and does not match is unselected, and matches are found by id, label, type and property value", () => {
  const g = graph(PEOPLE);
  g.cy.getElementById("#1:0").select();
  g.search("Bob");
  assert.deepEqual(g.selected(), ["#1:1"]);
  // one search at a time on a clean selection: each of the four fields finds its element
  const finds = { "#2:0": ["#2:0"], Knows: ["#9:0"], Rome: ["#1:0", "#2:0"], 2020: ["#9:0"] };
  for (const text of Object.keys(finds)) {
    g.cy.elements().unselect();
    g.search(text);
    assert.deepEqual(g.selected(), finds[text], "search for " + text);
  }
  g.cy.destroy();
});

test("with the cumulative selection on, a search adds to the selection", () => {
  const g = graph(PEOPLE, true);
  g.cy.getElementById("#1:0").select();
  g.search("Bob");
  assert.deepEqual(g.selected(), ["#1:0", "#1:1"]);
  g.cy.destroy();
});

test("the search asks the graph for its elements a fixed number of times, not once per element", () => {
  const elements = [];
  for (let i = 0; i < 300; i++) elements.push({ data: { id: "n" + i, label: "L" + i, type: "V", properties: { name: "name" + i } } });
  for (let i = 1; i < 300; i++) elements.push({ data: { id: "e" + i, source: "n" + i, target: "n" + (i - 1), type: "E", properties: {} } });
  const g = graph(elements);
  g.search("name299");
  assert.deepEqual(g.selected(), ["n299"]);
  assert.ok(g.elementsCalls() <= 3, "the element list was requested " + g.elementsCalls() + " times for 599 elements");
  g.cy.destroy();
});

test("select neighbours keeps a neighbour that was selected already", () => {
  const g = graph(PEOPLE);
  g.cy.getElementById("#1:0").select();
  g.cy.getElementById("#1:1").select();
  g.neighbours(1);
  // each of the two is a neighbour of the other, and the edge between them is one too: all three end up selected
  assert.deepEqual(g.selected(), ["#1:0", "#1:1", "#9:0"]);
  g.cy.destroy();
});
