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

// "Add to graph": running a query and merging its graph result into the graph on the canvas.
//
// The merge is appendToGraph() of js/studio-graph-widget.js, run here against a real (headless) Cytoscape graph:
// what must hold is that a repeated or partial result never duplicates an element, never draws an edge without both of
// its endpoints, never goes past the max-result limit, and leaves the vertices already drawn where they are. The
// button's guard (graphAppendBlockedReason) and the request flow (appendQueryToGraph of js/studio-database.js) are
// driven through stubs of jQuery and the editor, so the failure and the empty paths are exercised without a server.
//
//     node --test studio/test/graph-append-query.test.js

const { test, beforeEach } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const STUDIO = path.join(__dirname, "..");
const JS_DIR = path.join(STUDIO, "src", "main", "resources", "static", "js");
const widgetSrc = fs.readFileSync(path.join(JS_DIR, "studio-graph-widget.js"), "utf8");
const databaseSrc = fs.readFileSync(path.join(JS_DIR, "studio-database.js"), "utf8");

// Cytoscape recognises a plain object by its constructor: the graph is built in this realm, not in a vm context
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

// The page globals the functions read, and the stubs of what lives in other scripts
var globalCy = null;
var globalResultset = null;
var globalRenderedVerticesRID = {};
var globalTotalEdges = 0;
var globalGraphMaxResult = 1000;
var globalGraphSettings = { nodeSize: 25, defaultLabel: "name", graphSpacing: 50, maxLabelLength: 45 };
var globalGraphDatabase = null;
var globalGraphAppendBusy = false;
var globalCredentials = "Basic dGVzdA==";

var notifications = [];
var errors = [];
var statusWarnings = [];
var laidOut = [];
var typeStyleRuns = 0;
var buttonStates = [];
var currentDatabase = "kb";
var activeTab = "tab-graph-sel";
var language = "sql";

function getOrCreateStyleTypeAttrib() {
  return null;
}
function assignTypeColor() {}
function assignProperties() {}
function setGraphStyles() {}
function updateGraphStatus(warning) {
  statusWarnings.push(warning);
}
function globalNotify(title, message, type) {
  notifications.push({ title, message, type });
}
function globalNotifyError(response) {
  errors.push(response);
}
function getCurrentDatabase() {
  return currentDatabase;
}
function encodeDatabaseName(name) {
  return name;
}
function vecModeForLanguage(l) {
  return l === "vector" || l === "hybrid" || l === "fulltext" ? l : null;
}
function chartIsPromQL(l) {
  return l === "promql";
}

for (const name of [
  "edgeIdentityKey",
  "recordIdentityKey",
  "classifyAppendResult",
  "pluralCount",
  "describeAppendResult",
  "reportAppendResult",
  "appendToGraph",
  "graphAppendBlockedReason",
  "updateGraphAppendButton",
  "createVertex",
  "createEdge",
  "graphTypeClass",
  "graphDefaultLabelPosition",
  "graphVertexSize",
  "graphNodeSize",
  "graphInsideLabelSize",
  "graphLabelIsInside",
  "resolveLabel",
  "resolveFullLabel",
  "graphDefaultLabelSetting",
  "graphLabelSetting",
  "graphLabelProperty",
]) {
  eval(extractFn(widgetSrc, name));
}
eval(extractFn(databaseSrc, "appendQueryToGraph"));

// What the real functions do in a browser, minus the browser: the layout is recorded (the vertices it is asked to
// move), the style rules are not needed by a headless graph
var GRAPH_LABEL_AUTO = "@auto";
var GRAPH_LABEL_NONE = "@none";
var GRAPH_LABEL_AUTO_PROPERTIES = ["name", "title", "label"];
const GRAPH_NODE_GROWTH_PER_DOUBLING = 0.3;
const GRAPH_NODE_MAX_GROWTH = 1.5;
function graphFilterRun() {}
function layoutAddedNodes(nodes) {
  laidOut.push(nodes.map((n) => n.id()).sort());
}
function applyGraphTypeStyles() {
  ++typeStyleRuns;
}

// ----- a Studio page: the DOM bits appendQueryToGraph touches, and the request -----

const dom = { spinner: "hidden", resultNum: null, graphSearch: "kept", limit: "100" };
const editorState = { selection: "", value: "select from Record" };
var editor = { getSelection: () => editorState.selection, getValue: () => editorState.value };
let pendingRequest = null;

function $(selector) {
  const chain = {
    val: (v) => {
      if (selector === "#inputLanguage") return language;
      if (selector === "#inputLimit") return dom.limit;
      if (selector === "#inputGraphSearch" && v !== undefined) dom.graphSearch = v;
      return chain;
    },
    attr: (name, value) => {
      if (selector === "#tabs-command .active" && name === "id") return activeTab;
      if (selector === "#addToGraphButton" && name === "title") buttonStates.push({ title: value });
      return chain;
    },
    prop: (name, value) => {
      if (selector === "#addToGraphButton" && name === "disabled") buttonStates.push({ disabled: value });
      return chain;
    },
    show: () => {
      if (selector === "#executeSpinner") dom.spinner = "shown";
      return chain;
    },
    hide: () => {
      if (selector === "#executeSpinner") dom.spinner = "hidden";
      return chain;
    },
    html: (v) => {
      if (selector === "#result-num") dom.resultNum = v;
      return chain;
    },
  };
  return chain;
}

const jQuery = {
  ajax: (settings) => {
    const handlers = {};
    const request = {
      done: (f) => ((handlers.done = f), request),
      fail: (f) => ((handlers.fail = f), request),
      always: (f) => ((handlers.always = f), request),
    };
    pendingRequest = { settings, handlers };
    return request;
  },
};

function respond(result) {
  pendingRequest.handlers.done({ result });
  pendingRequest.handlers.always();
}

function respondWithError(responseText) {
  pendingRequest.handlers.fail({ responseText });
  pendingRequest.handlers.always();
}

// ----- the fixture: two Entity vertices, a Chunk and a Record; MENTIONS (Chunk -> Entity) and OF_RECORD (Chunk -> Record) -----

const entityA = { r: "#1:0", t: "Entity", p: { name: "Kissimmee" }, i: 0, o: 0 };
const entityB = { r: "#1:1", t: "Entity", p: { name: "Kissimmee" }, i: 0, o: 0 };
const chunk = { r: "#2:0", t: "Chunk", p: { name: "chunk 1" }, i: 0, o: 0 };
const record = { r: "#3:0", t: "Record", p: { name: "record 1" }, i: 0, o: 0 };
const mentionsA = { r: "#4:0", t: "MENTIONS", o: "#2:0", i: "#1:0", p: {} };
const mentionsB = { r: "#4:1", t: "MENTIONS", o: "#2:0", i: "#1:1", p: {} };
const ofRecord = { r: "#5:0", t: "OF_RECORD", o: "#2:0", i: "#3:0", p: {} };

const clone = (x) => JSON.parse(JSON.stringify(x));

/** The graph as renderGraph() leaves it, built from the given result: the two entities and the chunk, by default. */
function loadGraph(result) {
  globalResultset = clone(result);
  globalRenderedVerticesRID = {};
  globalTotalEdges = 0;

  const elements = [];
  globalResultset.vertices.forEach((v, index) => {
    globalRenderedVerticesRID[v.r] = true;
    elements.push({ group: "nodes", data: createVertex(v), classes: v.t, position: { x: 100 * (index + 1), y: 50 * (index + 1) } });
  });
  globalResultset.edges.forEach((e) => {
    elements.push({ group: "edges", data: createEdge(e), classes: e.t });
    ++globalTotalEdges;
  });

  globalCy = cytoscape({ headless: true, elements });
  globalGraphDatabase = "kb";
}

const initialResult = () => ({
  vertices: [entityA, entityB, chunk],
  edges: [mentionsA, mentionsB],
  records: [{ "@rid": "#2:0", "@type": "Chunk", name: "chunk 1" }],
});

/** The result of "the Record of this Chunk": the Chunk it hangs off, the Record and the OF_RECORD edge. */
const recordResult = () => ({
  vertices: [chunk, record],
  edges: [ofRecord],
  records: [
    { "@rid": "#2:0", "@type": "Chunk", name: "chunk 1" },
    { "@rid": "#3:0", "@type": "Record", name: "record 1" },
  ],
});

const positions = () => {
  const out = {};
  globalCy.nodes().forEach((n) => (out[n.id()] = { x: n.position("x"), y: n.position("y") }));
  return out;
};

beforeEach(() => {
  if (globalCy != null) globalCy.destroy();
  globalCy = null;
  globalResultset = null;
  globalGraphMaxResult = 1000;
  globalGraphAppendBusy = false;
  notifications = [];
  errors = [];
  statusWarnings = [];
  laidOut = [];
  typeStyleRuns = 0;
  buttonStates = [];
  currentDatabase = "kb";
  activeTab = "tab-graph-sel";
  language = "sql";
  dom.spinner = "hidden";
  dom.resultNum = null;
  dom.graphSearch = "kept";
  pendingRequest = null;
  editorState.selection = "";
  editorState.value = "select from Record";
});

// ----- appendToGraph -----

test("appending the Record of a Chunk adds exactly that vertex and its edge, and keeps the others where they are", () => {
  loadGraph(initialResult());
  const before = positions();

  const summary = appendToGraph(recordResult());

  assert.equal(summary.addedVertices, 1, "only the Record is new");
  assert.equal(summary.addedEdges, 1, "only OF_RECORD is new");
  assert.equal(summary.skippedVertices, 1, "the Chunk was already there");
  assert.equal(summary.truncated, false);
  assert.equal(summary.outcome, "added");

  assert.equal(globalCy.nodes().length, 4);
  assert.equal(globalCy.edges().length, 3);
  assert.equal(globalCy.getElementById("#3:0").data("type"), "Record");
  assert.equal(globalCy.getElementById("#5:0").data("source"), "#2:0");
  assert.equal(globalCy.getElementById("#5:0").data("target"), "#3:0");
  assert.equal(Object.keys(globalRenderedVerticesRID).length, 4);
  assert.equal(globalTotalEdges, 3);

  // Only the new vertex is laid out: the layout of the whole graph is what would move the ones the user arranged
  assert.deepEqual(laidOut, [["#3:0"]]);
  assert.equal(typeStyleRuns, 1, "Record and OF_RECORD are types the graph has not drawn yet: their style rules are added");
  const after = positions();
  for (const rid of Object.keys(before)) assert.deepEqual(after[rid], before[rid], rid + " must not move");
});

test("only the rows not merged yet are added to the result set", () => {
  loadGraph(initialResult());

  appendToGraph(recordResult());

  // The Chunk row was already there: the Record row is the only one that is new
  assert.deepEqual(
    globalResultset.records.map((r) => r["@rid"]),
    ["#2:0", "#3:0"]
  );
  assert.equal(globalResultset.vertices.length, 4);
  assert.equal(globalResultset.edges.length, 3);
});

test("appending the same result again adds nothing, says everything was already there and does not grow the result set", () => {
  loadGraph(initialResult());
  appendToGraph(recordResult());
  laidOut = [];

  const summary = appendToGraph(recordResult());

  assert.equal(summary.addedVertices, 0);
  assert.equal(summary.addedEdges, 0);
  assert.equal(summary.skippedVertices, 2, "the Chunk and the Record");
  assert.equal(summary.skippedEdges, 1);
  assert.equal(summary.outcome, "nothingNew");

  assert.equal(globalCy.nodes().length, 4);
  assert.equal(globalCy.edges().length, 3);
  assert.equal(globalResultset.records.length, 2, "the rows of a result already merged are not merged again");
  assert.equal(globalResultset.vertices.length, 4);
  assert.equal(globalResultset.edges.length, 3);
  assert.deepEqual(laidOut, [], "nothing new, nothing to lay out");
  assert.equal(typeStyleRuns, 1, "no new type, no new style rules");
});

test("an edge whose endpoint is not on the canvas is not drawn", () => {
  loadGraph(initialResult());
  const dangling = { r: "#5:1", t: "OF_RECORD", o: "#2:0", i: "#3:0", p: {} };

  // The Record is not part of this result and not on the canvas: the edge has nowhere to end
  const summary = appendToGraph({ vertices: [], edges: [dangling], records: [] });

  assert.equal(summary.addedEdges, 0);
  assert.equal(summary.orphanEdges, 1);
  assert.equal(summary.outcome, "nothingNew");
  assert.equal(globalCy.edges().length, 2);
  assert.equal(globalCy.getElementById("#5:1").length, 0);
  assert.equal(globalResultset.edges.length, 2);
});

test("an edge between two vertices of the same result is drawn once both are on the canvas", () => {
  loadGraph(initialResult());

  const summary = appendToGraph({ vertices: [record], edges: [ofRecord], records: [] });

  assert.equal(summary.addedVertices, 1);
  assert.equal(summary.addedEdges, 1);
  assert.equal(summary.orphanEdges, 0);
});

test("an edge without a record id is not duplicated by a second append, nor by one already on the canvas", () => {
  const knows = { t: "KNOWS", o: "#1:0", i: "#1:1", p: { since: 2020 } };
  const result = initialResult();
  result.edges.push(knows);
  loadGraph(result);
  const edgesBefore = globalCy.edges().length;

  // The same edge, from a second query: it is already drawn, without an id to find it by
  const sameEdge = appendToGraph({ vertices: [], edges: [clone(knows)], records: [] });
  assert.equal(sameEdge.addedEdges, 0);
  assert.equal(sameEdge.skippedEdges, 1);
  assert.equal(globalCy.edges().length, edgesBefore);

  // A different edge between the same two vertices (another property) is a different edge
  const other = { t: "KNOWS", o: "#1:0", i: "#1:1", p: { since: 2021 } };
  const first = appendToGraph({ vertices: [], edges: [clone(other)], records: [] });
  assert.equal(first.addedEdges, 1);
  assert.equal(globalCy.edges().length, edgesBefore + 1);

  const again = appendToGraph({ vertices: [], edges: [clone(other)], records: [] });
  assert.equal(again.addedEdges, 0);
  assert.equal(again.skippedEdges, 1);
  assert.equal(globalCy.edges().length, edgesBefore + 1);
});

test("a result of rows only is classified as having no graph elements and leaves the graph untouched", () => {
  loadGraph(initialResult());
  const before = positions();

  const summary = appendToGraph({ vertices: [], edges: [], records: [{ count: 42 }] });

  assert.equal(summary.hadGraphElements, false);
  assert.equal(summary.outcome, "noGraphElements");
  assert.equal(globalCy.nodes().length, 3);
  assert.equal(globalCy.edges().length, 2);
  assert.deepEqual(positions(), before);
  assert.equal(globalResultset.records.length, 1, "table rows are not merged into a graph that did not change");
  assert.deepEqual(laidOut, []);

  // The fields can also be missing altogether
  assert.equal(appendToGraph({ records: [{ count: 42 }] }).outcome, "noGraphElements");
});

test("at the max-result limit the new vertices are refused and the truncation is reported", () => {
  loadGraph(initialResult());
  globalGraphMaxResult = 3;

  const summary = appendToGraph(recordResult());

  assert.equal(summary.addedVertices, 0);
  assert.equal(summary.refusedVertices, 1);
  assert.equal(summary.truncated, true);
  assert.equal(summary.outcome, "truncated");
  assert.equal(globalCy.nodes().length, 3, "the limit counts the vertices on the canvas");
  assert.equal(globalRenderedVerticesRID["#3:0"], undefined);
  assert.equal(summary.orphanEdges, 1, "the edge of a refused vertex has no endpoint to be drawn to");
  assert.equal(globalCy.edges().length, 2);
  assert.equal(globalResultset.records.length, 1);
});

test("a result that crosses the limit is added up to it", () => {
  loadGraph(initialResult());
  globalGraphMaxResult = 4;
  const moreRecords = { vertices: [record, { r: "#3:1", t: "Record", p: { name: "record 2" }, i: 0, o: 0 }], edges: [], records: [] };

  const summary = appendToGraph(moreRecords);

  assert.equal(summary.addedVertices, 1);
  assert.equal(summary.refusedVertices, 1);
  assert.equal(summary.truncated, true);
  assert.equal(globalCy.nodes().length, 4);
  assert.ok(globalCy.getElementById("#3:0").nonempty(), "the first one in the result is the one that fits");
});

test("a vertex cut from the graph can be added again", () => {
  loadGraph(initialResult());
  appendToGraph(recordResult());

  // removeGraphElement(): the vertex leaves the canvas and the maps, as the Cut command does
  globalCy.getElementById("#3:0").remove();
  delete globalRenderedVerticesRID["#3:0"];

  const summary = appendToGraph(recordResult());
  assert.equal(summary.addedVertices, 1);
  assert.ok(globalCy.getElementById("#3:0").nonempty());
});

test("there is nothing to append to without a graph", () => {
  assert.equal(appendToGraph(recordResult()), null);
  loadGraph(initialResult());
  assert.equal(appendToGraph(null), null);
});

// ----- the feedback -----

test("each outcome is described for the user, and only a limit hit raises the status warning", () => {
  loadGraph(initialResult());

  const added = describeAppendResult(appendToGraph(recordResult()));
  assert.equal(added.type, "success");
  assert.equal(added.message, "Added 1 vertex and 1 edge to the graph.");
  assert.equal(added.warning, undefined);

  const nothingNew = describeAppendResult(appendToGraph(recordResult()));
  assert.equal(nothingNew.type, "info");
  assert.match(nothingNew.message, /^Nothing new: all returned elements were already in the graph\.$/);

  const rows = describeAppendResult(appendToGraph({ vertices: [], edges: [], records: [{ count: 1 }] }));
  assert.equal(rows.type, "info");
  assert.match(rows.message, /no graph elements/);
  assert.match(rows.message, /graph is unchanged/);

  globalGraphMaxResult = 4;
  const truncated = describeAppendResult(appendToGraph({ vertices: [{ r: "#3:9", t: "Record", p: {}, i: 0, o: 0 }], edges: [], records: [] }));
  assert.equal(truncated.type, "warning");
  assert.match(truncated.message, /Added 0 vertices and 0 edges/);
  assert.match(truncated.message, /1 vertex not added: the graph reached the limit of 4 vertices/);
  assert.match(truncated.warning, /limit of 4 vertices/);
});

test("reportAppendResult notifies and updates the status line, and says nothing for no summary", () => {
  loadGraph(initialResult());

  reportAppendResult(null);
  assert.deepEqual(notifications, []);

  reportAppendResult(appendToGraph(recordResult()));
  assert.equal(notifications.length, 1);
  assert.equal(notifications[0].type, "success");
});

// ----- when the button can be used -----

test("a query can be added only to a graph of the current database on the Graph tab", () => {
  loadGraph(initialResult());
  assert.equal(graphAppendBlockedReason("kb", "sql", "tab-graph-sel"), null);

  assert.match(graphAppendBlockedReason("other", "sql", "tab-graph-sel"), /loaded from database kb, not other/, "another database");
  assert.match(graphAppendBlockedReason("kb", "sql", "tab-table-sel"), /Graph tab/, "another result tab");
  assert.match(graphAppendBlockedReason("kb", "vector", "tab-graph-sel"), /not a graph/, "index search");
  assert.match(graphAppendBlockedReason("kb", "hybrid", "tab-graph-sel"), /not a graph/);
  assert.match(graphAppendBlockedReason("kb", "fulltext", "tab-graph-sel"), /not a graph/);
  assert.match(graphAppendBlockedReason("kb", "promql", "tab-graph-sel"), /not a graph/, "PromQL");
  assert.match(graphAppendBlockedReason(null, "sql", "tab-graph-sel"), /Select a database/);

  globalGraphAppendBusy = true;
  assert.match(graphAppendBlockedReason("kb", "sql", "tab-graph-sel"), /already being added/, "one request at a time");
  globalGraphAppendBusy = false;

  globalResultset = null;
  assert.match(graphAppendBlockedReason("kb", "sql", "tab-graph-sel"), /no graph to add to/, "a new Run in flight has cleared the result");

  globalCy = null;
  assert.match(graphAppendBlockedReason("kb", "sql", "tab-graph-sel"), /no graph to add to/);
});

// ----- the request -----

test("the editor query is sent with the language, the selection and the auto limit, and its graph is merged", () => {
  loadGraph(initialResult());
  language = "opencypher";
  editorState.selection = "MATCH (c:Chunk)-[:OF_RECORD]->(r) RETURN r";
  dom.limit = "50";

  appendQueryToGraph();

  assert.equal(dom.spinner, "shown");
  assert.equal(globalGraphAppendBusy, true);
  const body = JSON.parse(pendingRequest.settings.data);
  assert.deepEqual(body, { language: "opencypher", command: "MATCH (c:Chunk)-[:OF_RECORD]->(r) RETURN r", limit: 50, serializer: "studio" });
  assert.equal(pendingRequest.settings.url, "api/v1/command/kb");

  respond(recordResult());

  assert.equal(dom.spinner, "hidden");
  assert.equal(globalGraphAppendBusy, false);
  assert.equal(globalCy.nodes().length, 4);
  assert.equal(notifications.at(-1).message, "Added 1 vertex and 1 edge to the graph.");
  assert.equal(dom.resultNum, "4 vertices, 3 edges");
  assert.equal(dom.graphSearch, "", "the graph search is reset like after a Run");
});

test("without a selection the whole editor is the query", () => {
  loadGraph(initialResult());
  editorState.value = "select from Record";

  appendQueryToGraph();

  assert.equal(JSON.parse(pendingRequest.settings.data).command, "select from Record");
});

test("a server error leaves the graph as it was, shows the error and hides the spinner", () => {
  loadGraph(initialResult());
  const before = positions();
  const recordsBefore = globalResultset.records.length;

  appendQueryToGraph();
  respondWithError('{"error":"Error on command","detail":"Syntax error"}');

  assert.deepEqual(errors, ['{"error":"Error on command","detail":"Syntax error"}']);
  assert.equal(dom.spinner, "hidden");
  assert.equal(globalGraphAppendBusy, false);
  assert.equal(globalCy.nodes().length, 3);
  assert.equal(globalCy.edges().length, 2);
  assert.deepEqual(positions(), before);
  assert.equal(globalResultset.records.length, recordsBefore);
  assert.deepEqual(notifications, [], "the error goes through globalNotifyError, not a second notification");
});

test("a result of rows only leaves the graph as it was and says so", () => {
  loadGraph(initialResult());

  appendQueryToGraph();
  respond({ vertices: [], edges: [], records: [{ count: 42 }] });

  assert.equal(dom.spinner, "hidden");
  assert.equal(globalCy.nodes().length, 3);
  assert.equal(notifications.length, 1);
  assert.match(notifications[0].message, /no graph elements/);
  assert.equal(dom.resultNum, null, "the counters still describe the graph");
});

test("a result already in the graph says so and changes nothing", () => {
  loadGraph(initialResult());
  appendToGraph(recordResult());
  notifications = [];

  appendQueryToGraph();
  respond(recordResult());

  assert.equal(globalCy.nodes().length, 4);
  assert.equal(notifications.length, 1);
  assert.match(notifications[0].message, /^Nothing new/);
});

test("a graph that was replaced while the query ran does not receive the result", () => {
  loadGraph(initialResult());

  appendQueryToGraph();
  const replaced = globalCy;
  loadGraph(initialResult());
  replaced.destroy();
  respond(recordResult());

  assert.equal(globalCy.nodes().length, 3, "the new graph is not touched");
  assert.equal(notifications.length, 1);
  assert.equal(notifications[0].type, "warning");
  assert.equal(globalGraphAppendBusy, false);
  assert.equal(dom.spinner, "hidden");
});

test("it never sends a request when it cannot append: another database, no graph, or an empty query", () => {
  loadGraph(initialResult());
  currentDatabase = "other";
  appendQueryToGraph();
  assert.equal(pendingRequest, null, "another database: nothing is sent, nothing is replaced");
  assert.match(notifications.at(-1).message, /loaded from database kb, not other/);

  currentDatabase = "kb";
  language = "vector";
  appendQueryToGraph();
  assert.equal(pendingRequest, null);

  language = "sql";
  editorState.value = "   ";
  appendQueryToGraph();
  assert.equal(pendingRequest, null);
  assert.equal(notifications.at(-1).message, "The query is empty.");

  editorState.value = "select from Record";
  globalCy.destroy();
  globalCy = null;
  appendQueryToGraph();
  assert.equal(pendingRequest, null);
  assert.equal(dom.spinner, "hidden");
});
