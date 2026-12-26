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

// Select > Shortest Path asks the database when the canvas cannot answer: two selected vertices, a direction, optional
// relationship types and a hop limit produce ONE shortest route, previewed as an ordered list of vertices and
// directed edges, and only "Add path" puts the missing pieces on the canvas.
//
// What is pinned here is what is easy to get wrong silently:
//  - the request carries validated RIDs and bounded options, and a route the database answered is verified (it must
//    start and end at the endpoints, follow real edge endpoints in the asked direction, stay within the hop limit and
//    be hydrated) before it is ever previewed;
//  - committing the preview adds only what is missing, positions it along the line between the endpoints, leaves the
//    positions of everything already loaded alone, and either completes or leaves every counter, map, style table,
//    array and the selection exactly as it found them.
//
// The commit runs the REAL widget code against a headless Cytoscape; only the DOM-bound calls are stubbed.
//
// Run with:
//
//     node --test studio/test/graph-path-preview.test.js

const { test, after } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const STUDIO = path.join(__dirname, "..");
const STATIC = path.join(STUDIO, "src", "main", "resources", "static");
const read = (file) => fs.readFileSync(path.join(STATIC, file), "utf8");
const cytoscape = require(path.join(STUDIO, "node_modules", "cytoscape"));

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
  return src.substring(start, i);
}

const widget = read("js/studio-graph-widget.js");
const functions = read("js/studio-graph-functions.js");
const graphState = read("js/studio-graph.js");

// The sizes and colours the widget reads are the source's own
for (const name of ["globalBgColors", "globalFgColors"]) {
  const m = new RegExp("^var " + name + " = \\[[^\\]]*\\];", "m").exec(graphState);
  if (!m) throw new Error("table not found: " + name);
  eval(m[0]);
}
for (const name of ["GRAPH_PATH_MAX_HOPS", "GRAPH_PATH_DEFAULT_HOPS", "GRAPH_PATH_DIRECTIONS"]) {
  const m = new RegExp("^var " + name + " = .*;$", "m").exec(functions);
  if (!m) throw new Error("constant not found: " + name);
  eval(m[0]);
}

// The page the widget runs in
var globalCy = null;
var globalResultset = null;
var globalRenderedVerticesRID = {};
var globalTotalEdges = 0;
var globalLastColorIndex = 0;
var globalGraphPropertiesPerType = {};
var globalGraphMaxResult = 1000;
var globalEnableElementPanel = true;
var globalSidebarTypeColors = {};
var globalGraphSettings = { types: {}, nodeSize: 25, maxLabelLength: 45, defaultLabel: "" };
var stored = [];
var styleRefreshes = 0;
var failStyleRefresh = false;
var statusUpdates = 0;
var globalStorageSave = (key, value) => stored.push(key);
var updateGraphStatus = () => statusUpdates++;
var displaySelectedNode = () => {};
var setGraphStyles = () => {
  styleRefreshes++;
  if (failStyleRefresh) throw new Error("style refresh failed");
};
var $ = () => ({ val: () => "" });

eval(extractFn(read("js/studio-utils.js"), "ownProperty"));
var GRAPH_LABEL_AUTO = "@auto";
var GRAPH_LABEL_NONE = "@none";
var GRAPH_LABEL_AUTO_PROPERTIES = ["name", "title", "label"];
var GRAPH_NODE_GROWTH_PER_DOUBLING = 0.3;
var GRAPH_NODE_MAX_GROWTH = 1.5;
var GRAPH_OUTSIDE_LABEL_WIDTH = 120;
var globalGraphTheme = { background: "#ffffff", label: "#222222" };
// the colour of a label is not what these tests are about
function graphReadableLabelColor(color) {
  return color;
}
for (const name of [
  "sqlRid",
  "getOrCreateStyleTypeAttrib",
  "saveGraphTypeStyles",
  "resolveLabel",
  "resolveFullLabel",
  "createVertex",
  "createEdge",
  "assignTypeColor",
  "assignProperties",
  "assignStyles",
  "commitPathPreview",
  "graphTypeClass",
  "graphNodeSize",
  "graphVertexSize",
  "graphDefaultLabelPosition",
  "graphInsideLabelSize",
  "graphLabelIsInside",
  "graphDefaultLabelSetting",
  "graphLabelSetting",
  "graphLabelProperty",
])
  eval(extractFn(widget, name));
for (const name of [
  "graphOperationInBatch",
  "graphPathBuildOptions",
  "graphPathCommand",
  "graphPathUnresolved",
  "graphPathWalk",
  "graphPathDescribe",
  "graphPathIsCurrent",
  "graphFinderFreePosition",
])
  eval(extractFn(functions, name));

// A headless Cytoscape keeps the process alive until it is destroyed
after(() => {
  if (globalCy != null && typeof globalCy.destroy === "function") globalCy.destroy();
});

// ----- fixtures -----

const vertex = (r, t, p) => ({ r: r, t: t, p: p || {}, i: 0, o: 0 });
const edge = (r, t, o, i) => ({ r: r, t: t, o: o, i: i, p: {} });

// Entity #1:0 <-MENTIONS(#11:0)- Chunk #5:0 -OF_RECORD(#12:0)-> Record #8:0
const ENTITY = vertex("#1:0", "Entity", { name: "Kissimmee" });
const CHUNK = vertex("#5:0", "Chunk", { text: "a passage" });
const RECORD = vertex("#8:0", "Record", { title: "Florida atlas" });
const MENTIONS = edge("#11:0", "MENTIONS", "#5:0", "#1:0");
const OF_RECORD = edge("#12:0", "OF_RECORD", "#5:0", "#8:0");
const TWO_HOP_PATH = ["#1:0", "#11:0", "#5:0", "#12:0", "#8:0"];
const BOTH = { direction: "BOTH", maxDepth: 3 };

function page(loaded, edges) {
  stored = [];
  styleRefreshes = 0;
  failStyleRefresh = false;
  statusUpdates = 0;
  globalLastColorIndex = 0;
  globalGraphPropertiesPerType = {};
  globalGraphSettings.types = {};
  globalGraphMaxResult = 1000;
  globalEnableElementPanel = true;
  globalResultset = { vertices: [], edges: [], records: [] };
  globalRenderedVerticesRID = {};
  globalTotalEdges = 0;

  const elements = [];
  const spots = {};
  let x = 0;
  for (const v of loaded) {
    assignTypeColor(v.t);
    assignProperties(v);
    globalResultset.vertices.push(v);
    globalRenderedVerticesRID[v.r] = true;
    elements.push({ group: "nodes", data: createVertex(v), classes: v.t });
    spots[v.r] = { x: x, y: 0 };
    x += 1000;
  }
  for (const e of edges || []) {
    assignTypeColor(e.t);
    assignProperties(e);
    globalResultset.edges.push(e);
    ++globalTotalEdges;
    elements.push({ group: "edges", data: createEdge(e), classes: e.t });
  }
  if (globalCy != null && typeof globalCy.destroy === "function") globalCy.destroy();
  globalCy = cytoscape({ headless: true, styleEnabled: true, elements: elements });
  // Vertices are a thousand apart on a line. (Cytoscape takes the position objects of the definitions over and a
  // headless one resets them, so they are set afterwards.)
  for (const rid in spots) globalCy.getElementById(rid).position(spots[rid]);
  return globalCy;
}

function preview(steps, source, target) {
  return { source: source, target: target, steps: steps };
}
const V = (v) => ({ kind: "vertex", rid: v.r, vertex: v });
const E = (e, forward) => ({ kind: "edge", rid: e.r, edge: e, forward: forward });
const TWO_HOP_STEPS = [V(ENTITY), E(MENTIONS, false), V(CHUNK), E(OF_RECORD, true), V(RECORD)];

function snapshot() {
  return JSON.stringify({
    ids: globalCy.elements().map((e) => e.id()),
    positions: globalCy.nodes().map((n) => [n.id(), n.position()]),
    selected: globalCy.elements(":selected").map((e) => e.id()),
    vertices: globalResultset.vertices.length,
    edges: globalResultset.edges.length,
    records: globalResultset.records.length,
    rendered: Object.keys(globalRenderedVerticesRID).sort(),
    totalEdges: globalTotalEdges,
    types: globalGraphSettings.types,
    properties: globalGraphPropertiesPerType,
    lastColor: globalLastColorIndex,
  });
}

// ----- the request -----

test("the options default to either direction, three hops and every relationship type", () => {
  assert.deepEqual(graphPathBuildOptions({ direction: "BOTH", edgeTypes: "", maxHops: "3" }), { options: { direction: "BOTH", maxDepth: 3 } });
  assert.equal(GRAPH_PATH_DEFAULT_HOPS, 3);
  assert.equal(GRAPH_PATH_MAX_HOPS, 10);
});

test("the hop limit is a whole number from 1 to 10", () => {
  for (const hops of [1, "10", " 4 "]) assert.ok(graphPathBuildOptions({ direction: "OUT", edgeTypes: "", maxHops: hops }).options, String(hops));
  for (const hops of [0, 11, -1, 2.5, "abc", "", null, undefined, "1e1", NaN])
    assert.match(graphPathBuildOptions({ direction: "OUT", edgeTypes: "", maxHops: hops }).error, /hops/i, String(hops));
});

test("only the three directions of the engine are accepted", () => {
  for (const direction of ["BOTH", "IN", "OUT"]) assert.equal(graphPathBuildOptions({ direction: direction, edgeTypes: "", maxHops: 3 }).options.direction, direction);
  for (const direction of ["both", "UP", "", null, "OUT; DROP TYPE X"]) assert.match(graphPathBuildOptions({ direction: direction, edgeTypes: "", maxHops: 3 }).error, /direction/i);
});

test("relationship types are a trimmed, de-duplicated list that is sent only when something was typed", () => {
  const typed = graphPathBuildOptions({ direction: "BOTH", edgeTypes: " MENTIONS , OF_RECORD,, MENTIONS ,", maxHops: 3 });
  assert.deepEqual(typed.options.edgeTypeNames, ["MENTIONS", "OF_RECORD"]);

  for (const blank of ["", "  ", ",,", null, undefined]) assert.ok(!("edgeTypeNames" in graphPathBuildOptions({ direction: "BOTH", edgeTypes: blank, maxHops: 3 }).options), String(blank));
});

test("the command takes validated RIDs and carries every option as a parameter, with edge:true", () => {
  const request = graphPathCommand("#1:0", "#8:0", { direction: "BOTH", maxDepth: 2, edgeTypeNames: ["it's"] });

  assert.equal(request.command, "SELECT shortestPath(#1:0, #8:0, :opts) AS path");
  assert.deepEqual(request.params, { opts: { direction: "BOTH", maxDepth: 2, edgeTypeNames: ["it's"], edge: true } });
  assert.ok(!request.command.includes("it's"), "a type name is a parameter, never part of the command text");
});

test("a value that is not a RID, or two equal endpoints, produce no command", () => {
  for (const bad of ["#1", "1:0", "#1:0 OR 1=1", "", null, undefined, 5]) {
    assert.equal(graphPathCommand(bad, "#8:0", BOTH), null, JSON.stringify(bad));
    assert.equal(graphPathCommand("#1:0", bad, BOTH), null, JSON.stringify(bad));
  }
  assert.equal(graphPathCommand("#1:0", "#1:0", BOTH), null);
});

// ----- the route that comes back -----

test("the entries of the route that were not hydrated are the ones to fetch", () => {
  assert.deepEqual(graphPathUnresolved(TWO_HOP_PATH, [ENTITY, RECORD], [MENTIONS]), ["#5:0", "#12:0"]);
  assert.deepEqual(graphPathUnresolved(TWO_HOP_PATH, [ENTITY, CHUNK, RECORD], [MENTIONS, OF_RECORD]), []);
  assert.deepEqual(graphPathUnresolved(["#1:0", "bad", "#8:0"], [ENTITY, RECORD], []), [], "something that is not a RID is not fetched");
});

test("a two-hop route is walked into ordered vertices and directed edges", () => {
  const walk = graphPathWalk(TWO_HOP_PATH, [ENTITY, CHUNK, RECORD], [MENTIONS, OF_RECORD], "#1:0", "#8:0", BOTH);

  assert.deepEqual(
    walk.steps.map((s) => s.kind + ":" + s.rid),
    ["vertex:#1:0", "edge:#11:0", "vertex:#5:0", "edge:#12:0", "vertex:#8:0"]
  );
  assert.equal(walk.hops, 2);
  assert.equal(walk.steps[1].forward, false, "MENTIONS points from the Chunk to the Entity: against the direction of travel");
  assert.equal(walk.steps[3].forward, true, "OF_RECORD points from the Chunk to the Record: with it");
});

test("the walk follows the edges, not the vertex ids interleaved among them", () => {
  // The engine answers vertex, edge, vertex, ...; what is trusted is the edges and their real endpoints
  const noisy = ["#1:0", "#11:0", "#999:9", "#12:0", "#8:0"];
  const walk = graphPathWalk(noisy, [ENTITY, CHUNK, RECORD], [MENTIONS, OF_RECORD], "#1:0", "#8:0", BOTH);
  assert.deepEqual(
    walk.steps.filter((s) => s.kind === "vertex").map((s) => s.rid),
    ["#1:0", "#5:0", "#8:0"]
  );
});

test("a route whose vertices and edges do not alternate is not a route", () => {
  assert.match(graphPathWalk(["#1:0", "#11:0", "#5:0", "#12:0"], [ENTITY, CHUNK], [MENTIONS, OF_RECORD], "#1:0", "#12:0", BOTH).error, /alternate|complete/);
});

test("a direction is honoured edge by edge", () => {
  const hydrated = [[ENTITY, CHUNK, RECORD], [MENTIONS, OF_RECORD]];
  // OUT from the Entity needs an edge that starts at the Entity: MENTIONS ends there
  assert.match(graphPathWalk(TWO_HOP_PATH, ...hydrated, "#1:0", "#8:0", { direction: "OUT", maxDepth: 3 }).error, /direction/i);
  // IN from the Entity follows edges that end there, then the Chunk's OF_RECORD ends at the Record, not at the Chunk
  assert.match(graphPathWalk(TWO_HOP_PATH, ...hydrated, "#1:0", "#8:0", { direction: "IN", maxDepth: 3 }).error, /direction/i);
  // From the Record to the Entity, IN is wrong too (OF_RECORD ends at the Record) and OUT is not a route either
  const reverse = ["#8:0", "#12:0", "#5:0", "#11:0", "#1:0"];
  assert.ok(graphPathWalk(reverse, ...hydrated, "#8:0", "#1:0", BOTH).steps);
  assert.match(graphPathWalk(reverse, ...hydrated, "#8:0", "#1:0", { direction: "OUT", maxDepth: 3 }).error, /direction/i);
  // Chunk -> Record along OUT is one honest hop
  const one = graphPathWalk(["#5:0", "#12:0", "#8:0"], ...hydrated, "#5:0", "#8:0", { direction: "OUT", maxDepth: 1 });
  assert.equal(one.hops, 1);
  assert.equal(one.steps[1].forward, true);
});

test("parallel edges: the one the route names is the one that is walked", () => {
  const parallel = edge("#11:1", "MENTIONS", "#5:0", "#1:0");
  const walk = graphPathWalk(["#5:0", "#11:1", "#1:0"], [ENTITY, CHUNK], [MENTIONS, parallel], "#5:0", "#1:0", BOTH);

  assert.deepEqual(
    walk.steps.map((s) => s.rid),
    ["#5:0", "#11:1", "#1:0"]
  );
});

test("a route is rejected unless it is complete, bounded and real", () => {
  const v = [ENTITY, CHUNK, RECORD];
  const e = [MENTIONS, OF_RECORD];

  assert.match(graphPathWalk(TWO_HOP_PATH, v, e, "#1:0", "#8:0", { direction: "BOTH", maxDepth: 1 }).error, /hop/i, "more hops than the limit");
  assert.match(graphPathWalk(TWO_HOP_PATH, v, e, "#5:0", "#8:0", BOTH).error, /start/i, "does not start at the source");
  assert.match(graphPathWalk(TWO_HOP_PATH, v, e, "#1:0", "#5:0", BOTH).error, /end/i, "does not end at the target");
  assert.match(graphPathWalk(["#1:0", "#11:0", "#5:0", "#12:0", "#8:0"], [ENTITY, RECORD], e, "#1:0", "#8:0", BOTH).error, /complete|missing|hydrat/i, "a vertex is not there");
  assert.match(graphPathWalk(["#1:0", "#11:0", "#5:0"], v, [], "#1:0", "#5:0", BOTH).error, /complete|missing|hydrat/i, "an edge is not there");
  assert.match(graphPathWalk(["#1:0"], v, e, "#1:0", "#8:0", BOTH).error, /end|route/i, "no edge at all");
  assert.match(graphPathWalk(null, v, e, "#1:0", "#8:0", BOTH).error, /route/i);
  // an edge whose endpoints are not where the walk stands
  const stray = edge("#11:0", "MENTIONS", "#7:0", "#7:1");
  assert.match(graphPathWalk(TWO_HOP_PATH, v, [stray, OF_RECORD], "#1:0", "#8:0", BOTH).error, /edge/i);
});

test("a route that revisits a vertex is not a shortest route and is rejected", () => {
  const loop = edge("#13:0", "MENTIONS", "#1:0", "#5:0");
  const walk = graphPathWalk(["#1:0", "#11:0", "#5:0", "#13:0", "#1:0"], [ENTITY, CHUNK], [MENTIONS, loop], "#1:0", "#1:0", BOTH);
  assert.match(walk.error, /twice/);
});

test("a describe pass marks what the canvas lacks and carries the raw elements to add", () => {
  const walk = graphPathWalk(TWO_HOP_PATH, [ENTITY, CHUNK, RECORD], [MENTIONS, OF_RECORD], "#1:0", "#8:0", BOTH);

  const described = graphPathDescribe(
    walk,
    (rid) => rid === "#1:0" || rid === "#8:0",
    () => false
  );

  assert.deepEqual(
    described.steps.map((s) => s.rid + ":" + s.onCanvas),
    ["#1:0:true", "#11:0:false", "#5:0:false", "#12:0:false", "#8:0:true"]
  );
  assert.deepEqual(described.missingVertices.map((v) => v.r), ["#5:0"]);
  assert.deepEqual(described.missingEdges.map((e) => e.r), ["#11:0", "#12:0"]);
  assert.equal(described.source, "#1:0");
  assert.equal(described.target, "#8:0");
});

test("a response is current only for the request it answers", () => {
  const realCy = globalCy;
  globalCy = {};
  const token = { seq: 3, cy: globalCy, database: "db" };
  var graphPath = { seq: 3 };
  var getCurrentDatabase = () => "db";
  eval(extractFn(functions, "graphPathIsCurrent"));

  assert.equal(graphPathIsCurrent(token), true);
  graphPath.seq = 4; // cancelled, closed, or any field edited
  assert.equal(graphPathIsCurrent(token), false);
  graphPath.seq = 3;
  getCurrentDatabase = () => "other";
  assert.equal(graphPathIsCurrent(token), false, "another database");
  getCurrentDatabase = () => "db";
  globalCy = {};
  assert.equal(graphPathIsCurrent(token), false, "another canvas");
  globalCy = realCy;
});

// ----- adding the route -----

test("only the missing vertices and edges are added, along the line between the endpoints", () => {
  const cy = page([ENTITY, RECORD], []);
  const before = snapshot();
  assert.ok(before.length > 0);

  const result = commitPathPreview(preview(TWO_HOP_STEPS, "#1:0", "#8:0"));

  assert.deepEqual(result, { ok: true, vertices: 1, edges: 2 });
  assert.equal(cy.nodes().length, 3);
  assert.equal(cy.edges().length, 2);
  const chunk = cy.getElementById("#5:0").position();
  assert.equal(chunk.x, 500, "the middle vertex of two hops sits half way between the endpoints (0 and 1000)");
  assert.equal(chunk.y, 0);
  assert.deepEqual(cy.getElementById("#1:0").position(), { x: 0, y: 0 }, "existing vertices do not move");
  assert.deepEqual(cy.getElementById("#8:0").position(), { x: 1000, y: 0 });

  assert.equal(globalResultset.vertices.length, 3);
  assert.equal(globalResultset.edges.length, 2);
  assert.equal(globalResultset.records.length, 0, "no records are added");
  assert.deepEqual(Object.keys(globalRenderedVerticesRID).sort(), ["#1:0", "#5:0", "#8:0"]);
  assert.equal(globalTotalEdges, 2);
  assert.equal(cy.getElementById("#11:0").data("source"), "#5:0");
  assert.equal(cy.getElementById("#11:0").data("target"), "#1:0", "the edge keeps its own direction");
  assert.ok(styleRefreshes >= 1);
  assert.ok(statusUpdates >= 1);
});

test("the whole route is highlighted and nothing else stays selected", () => {
  const cy = page([ENTITY, RECORD, vertex("#2:0", "Entity", { name: "Orlando" })], []);
  cy.getElementById("#2:0").select();

  commitPathPreview(preview(TWO_HOP_STEPS, "#1:0", "#8:0"));

  assert.deepEqual(
    cy.elements(":selected").map((e) => e.id()).sort(),
    ["#11:0", "#12:0", "#1:0", "#5:0", "#8:0"]
  );
});

test("a route that is already on the canvas adds nothing and still highlights", () => {
  const cy = page([ENTITY, CHUNK, RECORD], [MENTIONS, OF_RECORD]);

  const result = commitPathPreview(preview(TWO_HOP_STEPS, "#1:0", "#8:0"));

  assert.deepEqual(result, { ok: true, vertices: 0, edges: 0 });
  assert.equal(cy.elements().length, 5);
  assert.equal(globalResultset.vertices.length, 3);
  assert.equal(cy.elements(":selected").length, 5);
});

test("a parallel edge on the canvas does not stand in for the one the route names", () => {
  const parallel = edge("#11:1", "MENTIONS", "#5:0", "#1:0");
  const cy = page([ENTITY, CHUNK, RECORD], [parallel, OF_RECORD]);

  const result = commitPathPreview(preview(TWO_HOP_STEPS, "#1:0", "#8:0"));

  assert.deepEqual(result, { ok: true, vertices: 0, edges: 1 });
  assert.equal(cy.edges().length, 3, "both parallel edges are there now");
  assert.equal(globalTotalEdges, 3);
});

test("endpoints at the same spot still spread the new vertices apart", () => {
  const cy = page([ENTITY, RECORD], []);
  cy.getElementById("#8:0").position({ x: 0, y: 0 });

  commitPathPreview(preview(TWO_HOP_STEPS, "#1:0", "#8:0"));

  const chunk = cy.getElementById("#5:0").position();
  assert.ok(Math.hypot(chunk.x, chunk.y) > 0, "a vertex is not stacked on the endpoints");
});

test("a route that would pass the canvas ceiling is refused and changes nothing", () => {
  const cy = page([ENTITY, RECORD], []);
  globalGraphMaxResult = 2;
  const before = snapshot();

  const result = commitPathPreview(preview(TWO_HOP_STEPS, "#1:0", "#8:0"));

  assert.equal(result.ok, false);
  assert.match(result.error, /2/);
  assert.equal(snapshot(), before);
  assert.equal(cy.elements().length, 2);
});

test("an endpoint chosen by name that is not on the canvas is added with the route, in a row from the one that is", () => {
  const cy = page([ENTITY], []);
  const before = cy.getElementById("#1:0").position();

  const result = commitPathPreview(preview(TWO_HOP_STEPS, "#1:0", "#8:0"));

  assert.deepEqual(result, { ok: true, vertices: 2, edges: 2 }, "the Chunk and the Record");
  assert.deepEqual(cy.getElementById("#1:0").position(), before, "the endpoint that was loaded does not move");
  const chunk = cy.getElementById("#5:0").position();
  const record = cy.getElementById("#8:0").position();
  assert.ok(chunk.x > before.x && record.x > chunk.x, "one step per hop away from the loaded endpoint");
  assert.deepEqual(Object.keys(globalRenderedVerticesRID).sort(), ["#1:0", "#5:0", "#8:0"]);
  assert.equal(globalResultset.vertices.filter((v) => v.r === "#8:0").length, 1, "the added endpoint is published exactly once");
  assert.equal(cy.elements(":selected").length, 5, "the whole route is highlighted, endpoints included");
});

test("when it is the first endpoint that is missing the row runs back from the loaded last one", () => {
  const cy = page([RECORD], []);

  const result = commitPathPreview(preview(TWO_HOP_STEPS, "#1:0", "#8:0"));

  assert.deepEqual(result, { ok: true, vertices: 2, edges: 2 });
  const record = cy.getElementById("#8:0").position();
  assert.ok(cy.getElementById("#5:0").position().x < record.x);
  assert.ok(cy.getElementById("#1:0").position().x < cy.getElementById("#5:0").position().x);
});

test("with neither endpoint loaded the route is added around one spot, vertices apart", () => {
  const cy = page([vertex("#2:0", "Entity", { name: "Orlando" })], []);

  const result = commitPathPreview(preview(TWO_HOP_STEPS, "#1:0", "#8:0"));

  assert.deepEqual(result, { ok: true, vertices: 3, edges: 2 });
  const ids = ["#1:0", "#5:0", "#8:0"];
  for (let i = 0; i < ids.length; i++)
    for (let j = i + 1; j < ids.length; j++) {
      const a = cy.getElementById(ids[i]).position();
      const b = cy.getElementById(ids[j]).position();
      assert.ok(Math.hypot(a.x - b.x, a.y - b.y) >= 75, ids[i] + " and " + ids[j] + " are not stacked");
    }
});

test("the ceiling counts the endpoints that have to be added too", () => {
  const cy = page([ENTITY], []);
  globalGraphMaxResult = 2;
  const before = snapshot();

  const result = commitPathPreview(preview(TWO_HOP_STEPS, "#1:0", "#8:0"));

  assert.equal(result.ok, false);
  assert.match(result.error, /2 vertices|limit of 2/);
  assert.equal(snapshot(), before);
  assert.equal(cy.elements().length, 1);
});

test("a failure while adding a missing endpoint puts everything back, endpoints included", () => {
  const cy = page([ENTITY], []);
  const before = snapshot();
  failStyleRefresh = true;

  const result = commitPathPreview(preview(TWO_HOP_STEPS, "#1:0", "#8:0"));

  assert.equal(result.ok, false);
  assert.equal(snapshot(), before);
  assert.equal(cy.getElementById("#8:0").length, 0);
});

test("an edge whose endpoint is neither loaded nor part of the route is refused", () => {
  page([ENTITY, RECORD], []);
  const stray = edge("#11:0", "MENTIONS", "#77:0", "#1:0");
  const before = snapshot();

  const result = commitPathPreview(preview([V(ENTITY), E(stray, false), V(CHUNK), E(OF_RECORD, true), V(RECORD)], "#1:0", "#8:0"));

  assert.equal(result.ok, false);
  assert.equal(snapshot(), before);
});

test("a failure part way through restores the graph, the maps, the counters, the style tables and the selection", () => {
  const cy = page([ENTITY, RECORD], []);
  cy.getElementById("#1:0").select();
  const before = snapshot();
  failStyleRefresh = true;

  const result = commitPathPreview(preview(TWO_HOP_STEPS, "#1:0", "#8:0"));

  assert.equal(result.ok, false);
  assert.match(result.error, /style refresh failed/);
  assert.equal(snapshot(), before, "everything is as it was, including the type styles and properties the new elements registered");
  assert.equal(cy.getElementById("#5:0").length, 0);
  assert.equal(cy.getElementById("#11:0").length, 0);
});

test("a failure while the definitions are being built also leaves nothing behind", () => {
  const cy = page([ENTITY, RECORD], []);
  // A vertex whose properties cannot be read: the label of its type is taken from "name"
  globalGraphSettings.types.Chunk = { element: "v", labelText: "name", shapeColor: "#123456" };
  const poisoned = vertex("#5:0", "Chunk", {});
  Object.defineProperty(poisoned.p, "name", {
    get() {
      throw new Error("unreadable property");
    },
    enumerable: true,
  });
  const preSnapshot = snapshot();

  const result = commitPathPreview(preview([V(ENTITY), E(MENTIONS, false), V(poisoned), E(OF_RECORD, true), V(RECORD)], "#1:0", "#8:0"));

  assert.equal(result.ok, false);
  assert.equal(snapshot(), preSnapshot);
  assert.equal(cy.elements().length, 2);
});

test("a retry after a failure succeeds: nothing from the failed attempt was left to collide", () => {
  const cy = page([ENTITY, RECORD], []);
  failStyleRefresh = true;
  assert.equal(commitPathPreview(preview(TWO_HOP_STEPS, "#1:0", "#8:0")).ok, false);

  failStyleRefresh = false;
  const result = commitPathPreview(preview(TWO_HOP_STEPS, "#1:0", "#8:0"));

  assert.deepEqual(result, { ok: true, vertices: 1, edges: 2 });
  assert.equal(cy.elements().length, 5);
});

test("a find answer is current only for the text, canvas, database and request it was asked for", () => {
  const realCy = globalCy;
  globalCy = {};
  var graphPath = { find: { seq: 4 } };
  var text = "Kissimmee";
  var database = "db";
  var getCurrentDatabase = () => database;
  var graphPathFindText = () => text;
  eval(extractFn(functions, "graphPathFindIsCurrent"));
  const token = { seq: 4, cy: globalCy, database: "db", text: "Kissimmee" };

  assert.equal(graphPathFindIsCurrent(token), true);
  text = "Kissimme";
  assert.equal(graphPathFindIsCurrent(token), false, "the text was edited");
  text = "Kissimmee";
  graphPath.find.seq = 5;
  assert.equal(graphPathFindIsCurrent(token), false, "a newer search, the finder closed, or the endpoint chosen");
  graphPath.find.seq = 4;
  database = "other";
  assert.equal(graphPathFindIsCurrent(token), false, "another database");
  database = "db";
  globalCy = {};
  assert.equal(graphPathFindIsCurrent(token), false, "another canvas");
  globalCy = realCy;
});

test("a lone selected vertex is not left selected while the route is added, so its editor does not open", () => {
  const cy = page([ENTITY], []);
  cy.getElementById("#1:0").select();
  const selectedWhenBatchEnded = [];
  displaySelectedNode = () => selectedWhenBatchEnded.push(cy.nodes(":selected").length);

  commitPathPreview(preview(TWO_HOP_STEPS, "#1:0", "#8:0"));
  displaySelectedNode = () => {};

  assert.ok(selectedWhenBatchEnded.length > 0);
  assert.equal(selectedWhenBatchEnded[0], 0, "after the add batch nothing is selected: the editor panel is only opened for exactly one");
  assert.equal(selectedWhenBatchEnded[selectedWhenBatchEnded.length - 1], 3, "after the highlight the whole route is");
});

test("a one-hop route does not open the editor of its lone edge: the edge handler honours the batch guard", () => {
  var openRecordEditor = (rid) => opened.push(rid);
  var cancelRecordEditor = () => {};
  var opened = [];
  eval(extractFn(widget, "displaySelectedEdge"));
  const cy = page([ENTITY, CHUNK], []);
  cy.on("select", "edge", () => displaySelectedEdge());
  const oneHop = preview([V(ENTITY), E(MENTIONS, false), V(CHUNK)], "#1:0", "#5:0");

  const result = commitPathPreview(oneHop);

  assert.deepEqual(result, { ok: true, vertices: 0, edges: 1 });
  assert.equal(cy.elements(":selected").length, 3, "the route is highlighted");
  assert.deepEqual(opened, [], "no record editor opened for the single edge");

  // outside a batch, selecting exactly one edge still opens it, as before
  cy.elements().unselect();
  cy.getElementById("#11:0").select();
  assert.equal(opened.length, 1);
});
