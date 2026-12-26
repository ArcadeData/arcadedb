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

// The graph filter (js/studio-graph-filter.js): hiding and showing what is on the canvas without losing the graph.
//
// The filter is checked against a real headless Cytoscape graph: two Entity vertices that share a name (different
// RIDs), a Chunk that MENTIONS both, a Record the Chunk is OF_RECORD, and a RELATES_TO edge between the entities. What
// has to hold is what the filter promises: only the elements it names change visibility, an edge never outlives a
// hidden endpoint, a condition touches only its own type, and neither positions, pins, selection of what is still
// visible, the viewport nor the layout are touched. "Show all" has to restore everything even when the filter matches
// nothing.
//
//     node --test studio/test/graph-filter.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const STUDIO = path.join(__dirname, "..");
const JS_DIR = path.join(STUDIO, "src", "main", "resources", "static", "js");
const FILTER_SRC = fs.readFileSync(path.join(JS_DIR, "studio-graph-filter.js"), "utf8");
const FUNCTIONS_SRC = fs.readFileSync(path.join(JS_DIR, "studio-graph-functions.js"), "utf8");
const cytoscape = require(path.join(STUDIO, "node_modules", "cytoscape"));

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

/** A jQuery stub whose Filters panel is closed (so the panel is never rendered): the wiring only has to find it hidden */
function jqueryStub() {
  const chain = {};
  for (const name of ["toggleClass", "text", "val", "attr", "html", "empty", "append", "find"]) chain[name] = () => chain;
  chain.hasClass = () => true;
  return () => chain;
}

/**
 * The filter script with the page globals it reads. It runs in this realm (not a vm context) so Cytoscape recognises
 * the plain objects it is given.
 */
function buildPage() {
  const globals = {
    globalCy: null,
    $: jqueryStub(),
    escapeHtml: (s) => String(s),
    getOrCreateStyleTypeAttrib: () => "gray",
    studioAction: () => "",
    STUDIO_ARG_CHECKED: { $: "checked" },
    graphOperationInBatch: (callback) => callback(),
    displaySelectedNode: () => {},
  };
  const factory = new Function(
    "__globals",
    "with (__globals) {" +
      FILTER_SRC +
      "\nreturn { GRAPH_FILTER_HIDDEN_CLASS, graphFilterNewState, graphFilterIsActive, graphFilterValueMatches," +
      " graphFilterElementVisible, graphFilterBuildCondition, graphFilterDefaultOperator, graphFilterApply, graphFilterStyleRule," +
      " graphFilterInventory, graphFilterIsHidden, graphFilterToggleType, graphFilterShowAll, graphFilterAddCondition," +
      " graphFilterRemoveCondition, graphFilterRun, graphFilterReset, graphFilterDescribeCondition," +
      " get globalGraphFilter() { return globalGraphFilter; }, set globalGraphFilter(v) { globalGraphFilter = v; } }; }"
  );
  const page = factory(globals);
  page.globals = globals;
  return page;
}

const VERTICES = [
  { id: "#1:0", type: "Entity", properties: { name: "Kissimmee", score: 0.9 } },
  { id: "#1:1", type: "Entity", properties: { name: "Kissimmee", score: 0.2 } },
  { id: "#2:0", type: "Chunk", properties: { text: "Kissimmee is in Florida" } },
  { id: "#3:0", type: "Record", properties: { title: "Florida" } },
];
const EDGES = [
  { id: "#4:0", type: "MENTIONS", source: "#2:0", target: "#1:0", properties: {} },
  { id: "#4:1", type: "MENTIONS", source: "#2:0", target: "#1:1", properties: {} },
  { id: "#5:0", type: "OF_RECORD", source: "#2:0", target: "#3:0", properties: {} },
  { id: "#6:0", type: "RELATES_TO", source: "#1:0", target: "#1:1", properties: { weight: 3 } },
];

function buildGraph(page) {
  const cy = cytoscape({ headless: true, styleEnabled: true, style: [page.graphFilterStyleRule()] });
  VERTICES.forEach((v, i) => cy.add({ group: "nodes", data: JSON.parse(JSON.stringify(v)), classes: v.type, position: { x: 100 * i, y: 50 * i } }));
  EDGES.forEach((e) => cy.add({ group: "edges", data: JSON.parse(JSON.stringify(e)), classes: e.type }));
  return cy;
}

// Every element id with whether it is hidden by the filter
function hiddenIds(page, cy) {
  return cy
    .elements()
    .filter((e) => page.graphFilterIsHidden(e))
    .map((e) => e.id())
    .sort();
}

function withGraph(fn) {
  const page = buildPage();
  const cy = buildGraph(page);
  page.globals.globalCy = cy;
  try {
    fn(page, cy);
  } finally {
    cy.destroy();
  }
}

test("turning RELATES_TO off hides only that edge and turning it on restores it, without moving or re-laying-out anything", () => {
  withGraph((page, cy) => {
    const positions = JSON.stringify(cy.nodes().map((n) => [n.id(), n.position()]));
    cy.getElementById("#1:0").lock();
    const zoom = cy.zoom();
    const pan = cy.pan();
    let layouts = 0;
    cy.layout = cy.makeLayout = () => {
      layouts++;
      throw new Error("the filter must not run a layout");
    };

    page.graphFilterToggleType("RELATES_TO", false);
    assert.deepEqual(hiddenIds(page, cy), ["#6:0"], "only the RELATES_TO edge is hidden");
    assert.equal(cy.getElementById("#6:0").style("display"), "none", "hidden means display: none, the element is still in the graph");
    assert.equal(cy.elements().length, VERTICES.length + EDGES.length, "nothing was removed");

    page.graphFilterToggleType("RELATES_TO", true);
    assert.deepEqual(hiddenIds(page, cy), [], "the edge is back and nothing else changed");
    assert.equal(cy.getElementById("#6:0").style("display"), "element");

    assert.equal(JSON.stringify(cy.nodes().map((n) => [n.id(), n.position()])), positions, "node positions are unchanged");
    assert.equal(cy.getElementById("#1:0").locked(), true, "a pinned (locked) node stays locked");
    assert.equal(cy.getElementById("#1:1").locked(), false);
    assert.equal(cy.zoom(), zoom);
    assert.deepEqual(cy.pan(), pan);
    assert.equal(layouts, 0);
  });
});

test("hiding Entity hides the entities and every edge touching them, but not Chunk, Record or OF_RECORD; showing restores", () => {
  withGraph((page, cy) => {
    page.graphFilterToggleType("Entity", false);
    assert.deepEqual(hiddenIds(page, cy), ["#1:0", "#1:1", "#4:0", "#4:1", "#6:0"]);
    assert.equal(cy.getElementById("#2:0").style("display"), "element", "Chunk stays visible");
    assert.equal(cy.getElementById("#3:0").style("display"), "element", "Record stays visible");
    assert.equal(cy.getElementById("#5:0").style("display"), "element", "OF_RECORD stays visible");

    page.graphFilterToggleType("Entity", true);
    assert.deepEqual(hiddenIds(page, cy), []);
  });
});

test("an edge returns only when its own type and both endpoints are visible", () => {
  withGraph((page, cy) => {
    page.graphFilterToggleType("Entity", false);
    page.graphFilterToggleType("MENTIONS", false);
    page.graphFilterToggleType("Entity", true);
    assert.deepEqual(hiddenIds(page, cy), ["#4:0", "#4:1"], "MENTIONS stays hidden by its own switch, RELATES_TO is back");

    page.graphFilterToggleType("Chunk", false);
    page.graphFilterToggleType("MENTIONS", true);
    assert.deepEqual(hiddenIds(page, cy), ["#2:0", "#4:0", "#4:1", "#5:0"], "the Chunk's edges stay hidden while the Chunk is");
  });
});

test("a property condition hides only the non-matching elements of its own type", () => {
  withGraph((page, cy) => {
    const add = (type, property, operator, value) => {
      const result = page.graphFilterBuildCondition(type, property, operator, value);
      assert.equal(result.error, undefined, result.error);
      page.globalGraphFilter.conditions.push(result.condition);
    };

    add("Entity", "name", "contains", "kiss");
    page.graphFilterRun();
    assert.deepEqual(hiddenIds(page, cy), [], "both entities match, case-insensitively");

    add("Entity", "score", ">=", "0.5");
    page.graphFilterRun();
    assert.deepEqual(hiddenIds(page, cy), ["#1:1", "#4:1", "#6:0"], "the low-score entity and its edges are hidden");
    assert.equal(cy.getElementById("#2:0").style("display"), "element", "the Chunk is untouched by a condition on Entity");
    assert.equal(cy.getElementById("#3:0").style("display"), "element");
    assert.equal(cy.getElementById("#5:0").style("display"), "element");
  });
});

test("an element without the property, or with a null one, does not match", () => {
  withGraph((page, cy) => {
    cy.getElementById("#1:1").data("properties", { name: "Kissimmee" });
    cy.getElementById("#1:0").data("properties", { name: "Kissimmee", score: null });
    for (const operator of ["=", "!=", ">", ">=", "<", "<=", "contains"]) {
      page.globalGraphFilter = page.graphFilterNewState();
      const operand = operator === "contains" ? "x" : "1";
      page.globalGraphFilter.conditions.push({ type: "Entity", property: "score", operator, value: operand });
      page.graphFilterRun();
      assert.deepEqual(hiddenIds(page, cy).filter((id) => id.startsWith("#1:")), ["#1:0", "#1:1"], "operator " + operator);
    }
  });
});

test("a condition matching nothing still reports counts and Show all restores everything", () => {
  withGraph((page, cy) => {
    page.globalGraphFilter.conditions.push({ type: "Entity", property: "name", operator: "contains", value: "no such name" });
    page.graphFilterToggleType("Record", false);

    assert.deepEqual(hiddenIds(page, cy), ["#1:0", "#1:1", "#3:0", "#4:0", "#4:1", "#5:0", "#6:0"]);
    const inventory = page.graphFilterInventory(cy);
    const entity = inventory.vertexTypes.find((t) => t.type === "Entity");
    assert.equal(entity.loaded, 2);
    assert.equal(entity.visible, 0, "counts are still reported with nothing visible");
    assert.equal(inventory.vertexTypes.find((t) => t.type === "Chunk").visible, 1);
    assert.equal(inventory.edgeTypes.find((t) => t.type === "MENTIONS").visible, 0);

    page.graphFilterShowAll();
    assert.deepEqual(hiddenIds(page, cy), []);
    assert.equal(page.graphFilterIsActive(page.globalGraphFilter), false);
    assert.equal(page.graphFilterInventory(cy).vertexTypes.find((t) => t.type === "Entity").visible, 2);
  });
});

test("the filter applies to elements appended later, and a replacement result starts with no filter", () => {
  withGraph((page, cy) => {
    page.globalGraphFilter.conditions.push({ type: "Entity", property: "score", operator: ">=", value: 0.5 });
    page.graphFilterToggleType("OF_RECORD", false);

    // an expansion adds a new entity (below the threshold), a new record and the edges to them
    cy.add({ group: "nodes", data: { id: "#1:2", type: "Entity", properties: { name: "Orlando", score: 0.1 } }, classes: "Entity" });
    cy.add({ group: "nodes", data: { id: "#1:3", type: "Entity", properties: { name: "Tampa", score: 0.8 } }, classes: "Entity" });
    cy.add({ group: "nodes", data: { id: "#3:1", type: "Record", properties: { title: "Tampa" } }, classes: "Record" });
    cy.add({ group: "edges", data: { id: "#4:2", type: "MENTIONS", source: "#2:0", target: "#1:2", properties: {} }, classes: "MENTIONS" });
    cy.add({ group: "edges", data: { id: "#4:3", type: "MENTIONS", source: "#2:0", target: "#1:3", properties: {} }, classes: "MENTIONS" });
    cy.add({ group: "edges", data: { id: "#5:1", type: "OF_RECORD", source: "#2:0", target: "#3:1", properties: {} }, classes: "OF_RECORD" });
    assert.deepEqual(hiddenIds(page, cy), ["#1:1", "#4:1", "#5:0", "#6:0"], "until the filter runs, the new elements are not filtered");

    page.graphFilterRun();
    assert.deepEqual(hiddenIds(page, cy), ["#1:1", "#1:2", "#4:1", "#4:2", "#5:0", "#5:1", "#6:0"]);

    page.graphFilterReset();
    assert.equal(page.graphFilterIsActive(page.globalGraphFilter), false, "a new result starts with a clean filter");
  });
});

test("filtering keeps the selection of what stays visible and unselects what it hides", () => {
  withGraph((page, cy) => {
    cy.getElementById("#2:0").select();
    cy.getElementById("#1:0").select();
    page.graphFilterToggleType("Entity", false);
    assert.equal(cy.getElementById("#2:0").selected(), true, "the Chunk stays selected");
    assert.equal(cy.getElementById("#1:0").selected(), false, "a hidden node is not left selected");
  });
});

test("the filter does not run when nothing is hidden and no filter is set", () => {
  withGraph((page, cy) => {
    let batches = 0;
    page.globals.graphOperationInBatch = (callback) => {
      batches++;
      callback();
    };
    page.graphFilterRun();
    assert.equal(batches, 0, "an append with no filter leaves the canvas alone");
    page.graphFilterToggleType("Chunk", false);
    assert.equal(batches, 1);
    page.graphFilterShowAll();
    assert.equal(batches, 2, "Show all runs once to unhide, even though the filter it leaves is empty");
  });
});

test("the inventory is built from the elements on the canvas, with visible and loaded counts and the properties found", () => {
  withGraph((page, cy) => {
    cy.remove(cy.getElementById("#3:0")); // a Cut: the Record type is gone from the canvas
    page.graphFilterToggleType("RELATES_TO", false);

    const inventory = page.graphFilterInventory(cy);
    assert.deepEqual(
      inventory.vertexTypes.map((t) => [t.type, t.visible, t.loaded]),
      [["Chunk", 1, 1], ["Entity", 2, 2]],
      "no Record row: it is not on the canvas"
    );
    assert.deepEqual(
      inventory.edgeTypes.map((t) => [t.type, t.visible, t.loaded]),
      [["MENTIONS", 2, 2], ["RELATES_TO", 0, 1]],
      "OF_RECORD went with its Record; RELATES_TO is loaded but not visible"
    );
    assert.deepEqual(inventory.vertexTypes.find((t) => t.type === "Entity").properties, [
      { name: "name", numeric: false },
      { name: "score", numeric: true },
    ]);
    assert.deepEqual(inventory.edgeTypes.find((t) => t.type === "RELATES_TO").properties, [{ name: "weight", numeric: true }]);
  });
});

test("a property is numeric only when all its non-null values are numbers", () => {
  const page = buildPage();
  const cy = cytoscape({ headless: true, styleEnabled: true });
  try {
    cy.add({ group: "nodes", data: { id: "a", type: "T", properties: { n: 1, s: "x", mix: 5, empty: null } } });
    cy.add({ group: "nodes", data: { id: "b", type: "T", properties: { n: null, s: "2", mix: "abc", empty: null } } });
    const props = page.graphFilterInventory(cy).vertexTypes[0].properties;
    const byName = Object.fromEntries(props.map((p) => [p.name, p.numeric]));
    assert.deepEqual(byName, { empty: false, mix: false, n: true, s: false });
  } finally {
    cy.destroy();
  }
});

test("the properties of a type list the record's own ones before the system ones (@rid, @cat)", () => {
  const page = buildPage();
  const cy = cytoscape({ headless: true, styleEnabled: true });
  try {
    cy.add({ group: "nodes", data: { id: "a", type: "T", properties: { "@cat": "v", "@rid": "#1:0", zeta: 1, alpha: 2 } } });
    const names = page.graphFilterInventory(cy).vertexTypes[0].properties.map((p) => p.name);
    assert.deepEqual(names, ["alpha", "zeta", "@cat", "@rid"]);
  } finally {
    cy.destroy();
  }
});

test("value matching: contains is case-insensitive, comparisons are numeric, null never matches", () => {
  const page = buildPage();
  const m = page.graphFilterValueMatches;
  assert.equal(m("Kissimmee", "contains", "KISS"), true);
  assert.equal(m("Kissimmee", "contains", "xyz"), false);
  assert.equal(m(12345, "contains", "234"), true);
  assert.equal(m(["a", "Kiss"], "contains", "kis"), true, "a list matches when any item does");
  assert.equal(m({ city: "Kissimmee" }, "contains", "kiss"), true);
  assert.equal(m(0.5, ">=", 0.5), true);
  assert.equal(m(0.4999, ">=", 0.5), false);
  assert.equal(m("10", ">", 9), true, "numeric strings compare as numbers, 10 > 9 and not '10' < '9'");
  assert.equal(m("abc", ">", 1), false, "a non-numeric value fails a numeric comparison");
  assert.equal(m(1, "=", 1), true);
  assert.equal(m(1, "!=", 2), true);
  assert.equal(m("Abc", "=", "aBC"), true);
  assert.equal(m("Abc", "!=", "abd"), true);
  assert.equal(m([1, 2], "!=", 2), false, "!= on a list holds only when no item equals");
  assert.equal(m(null, "!=", 1), false);
  assert.equal(m(undefined, "contains", ""), false);
  assert.equal(m(false, "contains", "fal"), true);
  assert.equal(m(true, ">", 0), false, "a boolean is not a number");
});

test("the condition form refuses what cannot be a condition", () => {
  const page = buildPage();
  const build = page.graphFilterBuildCondition;
  assert.deepEqual(build("Entity", "score", ">=", "0.5"), { condition: { type: "Entity", property: "score", operator: ">=", value: 0.5 } });
  assert.deepEqual(build("Entity", "name", "contains", "Kiss"), { condition: { type: "Entity", property: "name", operator: "contains", value: "Kiss" } });
  assert.ok(build("Entity", "score", ">=", "high").error, "a numeric operator needs a number");
  assert.ok(build("Entity", "score", "<", "").error);
  assert.ok(build("", "score", "=", "1").error, "no type");
  assert.ok(build("Entity", "", "=", "1").error, "no property");
  assert.ok(build("Entity", "name", "like", "x").error, "unknown operator");
  assert.equal(page.graphFilterDefaultOperator(true), ">=");
  assert.equal(page.graphFilterDefaultOperator(false), "contains");
});

test("a type named like an Object.prototype member is an ordinary type", () => {
  withGraph((page, cy) => {
    cy.add({ group: "nodes", data: { id: "p", type: "constructor", properties: {} }, classes: "constructor" });
    assert.equal(page.graphFilterIsActive(page.globalGraphFilter), false);
    page.graphFilterApply(cy, page.globalGraphFilter);
    assert.equal(page.graphFilterIsHidden(cy.getElementById("p")), false);
    page.graphFilterToggleType("constructor", false);
    assert.deepEqual(hiddenIds(page, cy), ["p"]);
  });
});

test("search in graph does not select hidden elements", () => {
  withGraph((page, cy) => {
    const globals = Object.assign({}, page.globals, {
      globalGraphSettings: { cumulativeSelection: false },
      $: () => ({ val: () => "Kissimmee" }),
      graphFilterIsHidden: page.graphFilterIsHidden,
    });
    const search = new Function("__globals", "with (__globals) {" + extractFn(FUNCTIONS_SRC, "searchInGraph") + "\nreturn searchInGraph; }")(globals);

    page.graphFilterToggleType("Chunk", false);
    page.globalGraphFilter.conditions.push({ type: "Entity", property: "score", operator: ">=", value: 0.5 });
    page.graphFilterRun();
    search();
    assert.deepEqual(
      cy.elements(":selected").map((e) => e.id()).sort(),
      ["#1:0"],
      "the Chunk text and the low-score entity also contain the text, but they are hidden"
    );

    page.graphFilterShowAll();
    cy.elements().unselect();
    search();
    assert.deepEqual(
      cy.elements(":selected").map((e) => e.id()).sort(),
      ["#1:0", "#1:1", "#2:0"]
    );
  });
});
