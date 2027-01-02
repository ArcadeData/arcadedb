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

// The vertex finder of the graph view: typing in the Graph search box lists the loaded vertices that match, and an
// explicit "Search database" action finds vertices that are not on the canvas yet, by exact RID or through a
// full-text index. The hits of both are merged BY RID, never by label, so two entities that share a name stay two
// choices.
//
// The row building, the merge and the request assembly are pure functions of plain values; the jQuery handlers
// only collect the input and paint the rows. What these tests pin is the part that is easy to get wrong silently:
// merging, validation of the RIDs the server answered, keeping only the vertices that were asked for, and the
// capacity and staleness rules.
//
// Run with:
//
//     node --test studio/test/graph-vertex-finder.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const STATIC = path.join(__dirname, "..", "src", "main", "resources", "static");
const read = (file) => fs.readFileSync(path.join(STATIC, file), "utf8");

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
const vector = read("js/studio-vector.js");

eval(extractFn(widget, "sqlRid"));
for (const name of ["vecParseInteger", "vecCheckBound", "vecBuildRequest"]) eval(extractFn(vector, name));
var VEC_MODES = { search: { path: "search" }, hybrid: { path: "hybrid" }, fulltext: { path: "fulltext" } };
// the sizes the pure functions use are the source's own, not a copy that could drift
for (const name of ["GRAPH_FINDER_DATABASE_LIMIT", "GRAPH_FINDER_SNIPPET_MAX", "GRAPH_FINDER_LABEL_PROPERTIES"]) {
  const m = new RegExp("^var " + name + " = .*;$", "m").exec(functions);
  if (!m) throw new Error("constant not found: " + name);
  eval(m[0]);
}
for (const name of [
  "graphFinderSnippetText",
  "graphFinderLabel",
  "graphFinderDetails",
  "graphFinderRow",
  "graphFinderMatchField",
  "graphFinderLocalRows",
  "graphFinderDatabaseRids",
  "graphFinderFetchCommand",
  "graphFinderDatabaseRows",
  "graphFinderMergeRows",
  "graphFinderEscapeQuery",
  "graphFinderBuildSearch",
  "graphFinderCapacityReason",
  "graphFinderFreePosition",
  "graphFinderIsCurrent",
])
  eval(extractFn(functions, name));

const node = (id, type, props, label) => ({ id, type, label: label == null ? "" : label, properties: props || {} });

test("a node matches on its RID, type, label or any property value, ignoring case", () => {
  const data = node("#1:0", "Entity", { name: "Kissimmee", kind: "city" }, "Kiss");

  assert.deepEqual(graphFinderMatchField(data, "#1:0"), { field: "@rid", value: "#1:0" });
  assert.equal(graphFinderMatchField(data, "entity").field, "@type");
  assert.equal(graphFinderMatchField(data, "KISS").field, "@label", "the label is checked before the properties");
  assert.deepEqual(graphFinderMatchField(node("#1:0", "Entity", { name: "Kissimmee" }), "SSIM"), { field: "name", value: "Kissimmee" });
  assert.equal(graphFinderMatchField(data, "Orlando"), null);
});

test("a metadata key the serializer adds to the properties is never offered as the matched property", () => {
  // "city" appears nowhere but in @cat: that is metadata, not something the user typed a name for
  assert.equal(graphFinderMatchField(node("#1:0", "Entity", { "@cat": "city" }), "city"), null);
  assert.deepEqual(graphFinderMatchField(node("#1:0", "Entity", { "@cat": "city", name: "Kissimmee" }), "kiss"), { field: "name", value: "Kissimmee" });
});

test("non-string property values are matched through their text, and null ones are skipped", () => {
  const data = node("#1:0", "Entity", { population: 2147, ref: null, tags: ["a", "b"] });
  assert.deepEqual(graphFinderMatchField(data, "214"), { field: "population", value: "2147" });
  assert.equal(graphFinderMatchField(data, "null"), null);
});

test("the other properties are listed so two vertices with the same name can be told apart", () => {
  const rows = graphFinderLocalRows(
    [node("#1:0", "Entity", { name: "Kissimmee", kind: "city", "@cat": "v" }), node("#1:1", "Entity", { name: "Kissimmee", kind: "river", empty: null })],
    "kissimmee",
    25
  ).rows;

  assert.deepEqual(rows[0].details, ["kind: city"], "the matched property is the snippet, not repeated, and @-metadata is not a detail");
  assert.deepEqual(rows[1].details, ["kind: river"], "a null value is not a detail");
});

test("a long matched value is shortened around the match", () => {
  const long = "x".repeat(200) + "NEEDLE" + "y".repeat(200);
  const hit = graphFinderMatchField(node("#1:0", "Doc", { body: long }), "needle");
  assert.ok(hit.value.includes("NEEDLE"));
  assert.ok(hit.value.length <= 90, "the snippet must stay one line in the list: " + hit.value.length);
});

test("local rows keep canvas order, stop at the limit and report how many more matched", () => {
  const nodes = [];
  for (let i = 0; i < 40; i++) nodes.push(node("#1:" + i, "Entity", { name: "Kissimmee " + i }));
  nodes.push(node("#2:0", "Chunk", { text: "nothing" }));

  const result = graphFinderLocalRows(nodes, "kissimmee", 25);

  assert.equal(result.rows.length, 25);
  assert.equal(result.total, 40);
  assert.equal(result.rows[0].rid, "#1:0");
  assert.equal(result.rows[0].onCanvas, true);
  assert.deepEqual(result.rows[0].snippet, { field: "name", value: "Kissimmee 0" });
});

test("an empty needle matches nothing instead of listing the whole canvas", () => {
  assert.deepEqual(graphFinderLocalRows([node("#1:0", "Entity", { name: "a" })], "", 25), { rows: [], total: 0 });
  assert.deepEqual(graphFinderLocalRows([node("#1:0", "Entity", { name: "a" })], "   ", 25), { rows: [], total: 0 });
});

test("the RIDs of a full-text answer are validated, de-duplicated and bounded", () => {
  const response = {
    results: [
      { rid: "#1:0" },
      { rid: "#1:1" },
      { rid: "#1:0" },
      { rid: "#1:2 OR 1=1" },
      { rid: "nope" },
      { rid: null },
      { score: 1 },
      { rid: "#3:7" },
    ],
  };

  assert.deepEqual(graphFinderDatabaseRids(response, 10), ["#1:0", "#1:1", "#3:7"]);
  assert.deepEqual(graphFinderDatabaseRids(response, 2), ["#1:0", "#1:1"]);
  assert.deepEqual(graphFinderDatabaseRids(null, 10), []);
  assert.deepEqual(graphFinderDatabaseRids({}, 10), []);
});

test("the fetch command lists only validated RIDs and nothing when there are none", () => {
  assert.equal(graphFinderFetchCommand(["#1:0", "#1:1"]), "SELECT FROM [#1:0,#1:1]");
  assert.equal(graphFinderFetchCommand(["#1:0", "#1:0) DROP TYPE Entity"]), "SELECT FROM [#1:0]");
  assert.equal(graphFinderFetchCommand([]), null);
  assert.equal(graphFinderFetchCommand(["bad"]), null);
});

test("only the requested vertices are kept: neighbours the serializer adds are not hits", () => {
  const result = {
    vertices: [
      { r: "#1:0", t: "Entity", p: { name: "Kissimmee" }, i: 1, o: 0 },
      { r: "#5:0", t: "Chunk", p: { text: "a neighbour" }, i: 0, o: 1 },
      { r: "#1:1", t: "Entity", p: { name: "Kissimmee", kind: "river" }, i: 0, o: 0 },
    ],
    edges: [{ r: "#9:0", t: "MENTIONS", i: "#1:0", o: "#5:0", p: {} }],
    records: [],
  };

  const rows = graphFinderDatabaseRows(result, ["#1:1", "#1:0"], "kissimmee");

  assert.deepEqual(
    rows.map((r) => r.rid),
    ["#1:1", "#1:0"],
    "the order is the full-text ranking, not the order the serializer happened to answer in"
  );
  assert.ok(rows.every((r) => r.vertex && r.vertex.r === r.rid));
  assert.equal(rows[1].type, "Entity");
  assert.deepEqual(rows[1].snippet, { field: "name", value: "Kissimmee" });
});

test("a requested RID that did not come back as a vertex is a disabled row with the reason, not a silent drop", () => {
  const result = { vertices: [{ r: "#1:0", t: "Entity", p: { name: "Kissimmee" }, i: 0, o: 0 }], edges: [], records: [] };

  const rows = graphFinderDatabaseRows(result, ["#1:0", "#8:3"], "kissimmee");

  assert.equal(rows.length, 2);
  assert.equal(rows[1].rid, "#8:3");
  assert.equal(rows[1].vertex, null);
  assert.match(rows[1].disabledReason, /not a vertex|not readable/i);
});

test("a malformed or empty answer yields no rows rather than throwing", () => {
  assert.deepEqual(graphFinderDatabaseRows(null, ["#1:0"], "x").map((r) => r.rid), ["#1:0"]);
  assert.deepEqual(graphFinderDatabaseRows({ vertices: [{ t: "Entity" }] }, [], "x"), []);
});

test("two entities that share a name stay two choices when only one is loaded", () => {
  const local = graphFinderLocalRows([node("#1:0", "Entity", { name: "Kissimmee" })], "Kissimmee", 25).rows;
  const database = graphFinderDatabaseRows(
    {
      vertices: [
        { r: "#1:0", t: "Entity", p: { name: "Kissimmee", kind: "city" }, i: 0, o: 0 },
        { r: "#1:1", t: "Entity", p: { name: "Kissimmee", kind: "river" }, i: 0, o: 0 },
      ],
    },
    ["#1:0", "#1:1"],
    "Kissimmee"
  );

  const merged = graphFinderMergeRows(local, database, (rid) => rid === "#1:0");

  assert.deepEqual(
    merged.map((r) => [r.rid, r.onCanvas]),
    [
      ["#1:0", true],
      ["#1:1", false],
    ],
    "three hits (one local, two from the database) are two vertices"
  );
});

test("the merge is by RID, not by label: equal labels with different RIDs are not collapsed", () => {
  const local = [
    { rid: "#1:0", type: "Entity", label: "Kissimmee", snippet: null, onCanvas: true },
    { rid: "#1:7", type: "Entity", label: "Kissimmee", snippet: null, onCanvas: true },
  ];
  const merged = graphFinderMergeRows(local, [], () => true);
  assert.equal(merged.length, 2);
});

test("a database hit that is already on the canvas but matched only through the index is listed once, as loaded", () => {
  // The full-text index stems and tokenizes; the local match is a substring test. A vertex can be a hit of one only.
  const database = [{ rid: "#1:5", type: "Entity", label: "", snippet: null, vertex: { r: "#1:5" }, disabledReason: null }];

  const merged = graphFinderMergeRows([], database, (rid) => rid === "#1:5");

  assert.equal(merged.length, 1);
  assert.equal(merged[0].onCanvas, true);
  assert.equal(merged[0].vertex, undefined, "nothing is to be fetched or added for a vertex that is already there");
});

test("loaded rows come first, then the database-only ones, each group in its own order", () => {
  const local = [
    { rid: "#1:2", type: "Entity", label: "", snippet: null, onCanvas: true },
    { rid: "#1:0", type: "Entity", label: "", snippet: null, onCanvas: true },
  ];
  const database = [
    { rid: "#1:9", type: "Entity", label: "", snippet: null, vertex: { r: "#1:9" }, disabledReason: null },
    { rid: "#1:0", type: "Entity", label: "", snippet: null, vertex: { r: "#1:0" }, disabledReason: null },
    { rid: "#1:4", type: "Entity", label: "", snippet: null, vertex: { r: "#1:4" }, disabledReason: null },
  ];

  const merged = graphFinderMergeRows(local, database, (rid) => rid === "#1:2" || rid === "#1:0");

  assert.deepEqual(
    merged.map((r) => r.rid),
    ["#1:2", "#1:0", "#1:9", "#1:4"]
  );
});

test("an exact RID is searched without any request body; anything else needs a chosen full-text index", () => {
  assert.deepEqual(graphFinderBuildSearch("#12:3", "rid", null), { rids: ["#12:3"] });
  assert.match(graphFinderBuildSearch("Kissimmee", "rid", null).error, /record id/i);

  const request = graphFinderBuildSearch("Kissimmee", "index:Entity[name]", null);
  assert.equal(request.request.path, "fulltext");
  assert.deepEqual(request.request.body, { queryText: "Kissimmee", indexName: "Entity[name]", limit: 25 });

  assert.match(graphFinderBuildSearch("Kissimmee", "", null).error, /index/i, "no unindexed scan is ever offered as a fallback");
  assert.match(graphFinderBuildSearch("   ", "index:Entity[name]", null).error, /required|empty|type/i);
});

test("the database search never asks for more than the bound the server advertised", () => {
  const bounds = { fulltext: { limit: { min: 1, max: 10, def: 10 } } };
  assert.match(graphFinderBuildSearch("Kissimmee", "index:Entity[name]", bounds).error, /limit/);
});

test("capacity: a vertex that is not on the canvas is refused once the canvas is at its ceiling", () => {
  assert.equal(graphFinderCapacityReason(99, 100), null);
  assert.match(graphFinderCapacityReason(100, 100), /100/);
  assert.match(graphFinderCapacityReason(150, 100), /100/);
  assert.equal(graphFinderCapacityReason(5, 0), null, "no ceiling configured means no refusal");
  assert.equal(graphFinderCapacityReason(5, undefined), null);
});

test("a new vertex goes to the middle of the view when nothing is there", () => {
  assert.deepEqual(graphFinderFreePosition({ x: 100, y: 50 }, [{ x: 900, y: 900 }], 75), { x: 100, y: 50 });
  assert.deepEqual(graphFinderFreePosition({ x: 100, y: 50 }, [], 75), { x: 100, y: 50 });
});

test("a new vertex never lands within the clearance of a loaded one", () => {
  const taken = [
    { x: 100, y: 50 },
    { x: 150, y: 50 },
    { x: 60, y: 20 },
  ];
  const point = graphFinderFreePosition({ x: 100, y: 50 }, taken, 75);

  for (const other of taken) assert.ok(Math.hypot(other.x - point.x, other.y - point.y) >= 75, JSON.stringify(point));
  assert.ok(Math.hypot(point.x - 100, point.y - 50) <= 3 * 75, "and it stays near the middle of the view");
});

test("what is typed is searched as typed: every Lucene operator character is escaped", () => {
  // The endpoint parses Lucene syntax. "St. Cloud (FL)" failed to parse and "AT&T" meant something else before this.
  assert.equal(graphFinderEscapeQuery("St. Cloud (FL)"), "St. Cloud \\(FL\\)");
  assert.equal(graphFinderEscapeQuery("AT&T"), "AT\\&T");
  assert.equal(graphFinderEscapeQuery("C++"), "C\\+\\+");
  assert.equal(graphFinderEscapeQuery("A-1"), "A\\-1");
  assert.equal(graphFinderEscapeQuery('say "hi" [now] {x} ~^*?:/!|\\'), 'say \\"hi\\" \\[now\\] \\{x\\} \\~\\^\\*\\?\\:\\/\\!\\|\\\\');
  assert.equal(graphFinderEscapeQuery("Kissimmee river"), "Kissimmee river", "plain words are untouched");
});

test("the request carries the escaped text, never the raw one", () => {
  const request = graphFinderBuildSearch("St. Cloud (FL)", "index:Entity[name]", null);
  assert.equal(request.request.body.queryText, "St. Cloud \\(FL\\)");
});

test("the Lucene word operators typed as part of a name are not operators", () => {
  assert.equal(graphFinderEscapeQuery("Tom AND Jerry"), "Tom and Jerry");
  assert.equal(graphFinderEscapeQuery("NOT"), "not");
  assert.equal(graphFinderEscapeQuery("Android"), "Android", "only whole words");
});

test("an answer is current only for the text, database, canvas and request it was asked for", () => {
  var globalCy = {};
  var graphFinder = { seq: 5 };
  var text = "Kissimmee";
  var database = "db";
  var getCurrentDatabase = () => database;
  var graphFinderText = () => text;
  eval(extractFn(functions, "graphFinderIsCurrent"));
  const token = { seq: 5, cy: globalCy, database: "db", text: "Kissimmee" };

  assert.equal(graphFinderIsCurrent(token), true);
  text = "Kissimme";
  assert.equal(graphFinderIsCurrent(token), false, "the text was edited");
  text = "Kissimmee";
  database = "other";
  assert.equal(graphFinderIsCurrent(token), false, "another database");
  database = "db";
  graphFinder.seq = 6;
  assert.equal(graphFinderIsCurrent(token), false, "a newer request or a reset");
  graphFinder.seq = 5;
  globalCy = {};
  assert.equal(graphFinderIsCurrent(token), false, "another canvas");
});
