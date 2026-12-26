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

// The split view of the query result (js/studio-split-view.js): the Table and the Graph side by side, linked through the
// record id. The real linking code runs here, against a headless Cytoscape and a stand-in for the DataTables API that
// models what the link depends on: the display order (sorting), the search filter, and the page length.
//
// The fixture is a small graph: two Entity vertices with the SAME name and different record ids, a Chunk that mentions
// both, a Record the Chunk belongs to, and their edges. Only the entities (and one edge) are rows of the table; the Chunk
// and the Record are graph-only neighbours.
//
//     node --test studio/test/split-view-link.test.js

const { test, afterEach } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const STUDIO = path.join(__dirname, "..");
const SRC = fs.readFileSync(path.join(STUDIO, "src", "main", "resources", "static", "js", "studio-split-view.js"), "utf8");
vm.runInThisContext(SRC, { filename: "studio-split-view.js" });

const cytoscape = require(path.join(STUDIO, "node_modules", "cytoscape"));

const E1 = "#10:0";
const E2 = "#10:1";
const CHUNK = "#11:0";
const RECORD = "#12:0";
const MENTIONS_1 = "#20:0";
const MENTIONS_2 = "#20:1";
const OF_RECORD = "#21:0";

// What the server returns for the query: graph elements and the rows (records) of the table
function fixtureResult() {
  return {
    vertices: [
      { r: E1, t: "Entity", p: { name: "Kissimmee" } },
      { r: E2, t: "Entity", p: { name: "Kissimmee" } },
      { r: CHUNK, t: "Chunk", p: {} },
      { r: RECORD, t: "Record", p: {} },
    ],
    edges: [
      { r: MENTIONS_1, t: "MENTIONS", o: CHUNK, i: E1 },
      { r: MENTIONS_2, t: "MENTIONS", o: CHUNK, i: E2 },
      { r: OF_RECORD, t: "OF_RECORD", o: CHUNK, i: RECORD },
    ],
    records: [
      { "@rid": E1, "@type": "Entity", name: "Kissimmee", confidence: 0.9 },
      { "@rid": E2, "@type": "Entity", name: "Kissimmee", confidence: 0.2 },
      { "@rid": MENTIONS_1, "@type": "MENTIONS" },
      { "@rid": "#13:0", "@type": "Entity", name: "Orlando", confidence: 0.5 }, // a row the graph does not hold
      { name: "no id", confidence: 0.1 }, // a projection row without a record id
    ],
  };
}

function buildCy(result) {
  const elements = [];
  for (const v of result.vertices) elements.push({ data: { id: v.r, type: v.t } });
  for (const e of result.edges) elements.push({ data: { id: e.r, source: e.o, target: e.i, type: e.t } });
  return cytoscape({ headless: true, styleEnabled: true, elements: elements });
}

/**
 * A stand-in for the DataTables API with the calls the link makes: rows({order, search}).indexes().toArray() and
 * page.len(). It honours the options like the real one: without order "current" the rows come in their original order,
 * without search "applied" the filter is ignored. Anything that would change the table (search, order, draw, page set)
 * is recorded in `mutations`, so a test can show the link never touches the user's filter or sorting.
 */
function stubDataTable(records, state) {
  const table = {
    state: state,
    mutations: [],
    page: Object.assign(
      function (n) {
        if (n !== undefined) table.mutations.push("page");
        return state.page || 0;
      },
      { len: () => state.pageLength }
    ),
    search: function () {
      table.mutations.push("search");
    },
    order: function () {
      table.mutations.push("order");
    },
    draw: function () {
      table.mutations.push("draw");
    },
    rows: function (opts) {
      let indexes = records.map((_, i) => i);
      if (opts && opts.search === "applied" && state.search)
        indexes = indexes.filter((i) => JSON.stringify(Object.values(records[i])).includes(state.search));
      if (opts && opts.order === "current" && state.orderBy) {
        const dir = state.orderDir === "desc" ? -1 : 1;
        indexes = indexes.slice().sort((a, b) => dir * ((records[a][state.orderBy] ?? 0) - (records[b][state.orderBy] ?? 0)));
      }
      return { indexes: () => ({ toArray: () => indexes }) };
    },
  };
  return table;
}

/** The link against a real graph and the stand-in table, with every effect on the page recorded. */
// A Cytoscape instance keeps the process alive: every one a test opens is destroyed, whether the test passed or not
const opened = [];
afterEach(() => {
  while (opened.length > 0) opened.pop().destroy();
});

function setup(tableState) {
  const result = fixtureResult();
  const cy = buildCy(result);
  const index = splitViewBuildRidIndex(result.records);
  const table = stubDataTable(result.records, Object.assign({ pageLength: 20 }, tableState || {}));
  const log = { highlights: [], reveals: [], statuses: [], centered: [], selectCalls: 0 };
  const host = {
    active: true,
    isActive: () => host.active,
    getCy: () => cy,
    getIndex: () => index,
    getTable: () => table,
    selectInGraph: (c, element) => {
      log.selectCalls++;
      c.elements(":selected").unselect();
      element.select();
    },
    centerOn: (element) => log.centered.push(element.id()),
    highlightRows: (rows) => log.highlights.push(Array.from(rows)),
    revealRow: (row, page) => log.reveals.push({ row: row, page: page }),
    setStatus: (text) => log.statuses.push(text),
  };
  const link = createSplitViewLink(host);
  const queue = [];
  splitViewBindGraph(cy, link, (fn) => queue.push(fn));
  opened.push(cy);
  const flush = () => {
    while (queue.length > 0) queue.shift()();
  };
  return { cy, index, table, log, host, link, queue, flush, result };
}

function selectedIds(cy) {
  return cy
    .elements(":selected")
    .map((e) => e.id())
    .sort();
}

// ---------------------------------------------------------------------------------------------------------------------
// 1. A row resolves by record id: the two same-name entities, in reverse order
// ---------------------------------------------------------------------------------------------------------------------

test("sorted so that the two same-name entities are in reverse order, the second row selects ITS graph node", () => {
  // Ascending confidence: row 1 (#10:1, 0.2) is shown first, row 0 (#10:0, 0.9) second. Both are called Kissimmee.
  const t = setup({ orderBy: "confidence", orderDir: "asc" });
  const displayed = splitViewTableView(t.table).displayed.filter((row) => row < 2);
  assert.deepEqual(displayed, [1, 0], "the table shows the entities in reverse order");

  const secondShown = displayed[1];
  const resolved = t.link.selectRow(secondShown);

  assert.equal(resolved.status, "ok");
  assert.equal(resolved.rid, E1, "the second displayed row is #10:0");
  assert.deepEqual(selectedIds(t.cy), [E1], "and the node selected in the graph is #10:0, not the first same-name node");
  assert.deepEqual(t.log.centered, [E1]);
  assert.deepEqual(t.log.highlights.at(-1), [0]);

  t.link.selectRow(displayed[0]);
  assert.deepEqual(selectedIds(t.cy), [E2], "the first displayed row is #10:1");
});

test("selecting a row never touches the user's sorting, search or page", () => {
  const t = setup({ orderBy: "confidence", orderDir: "asc", search: "Kissimmee" });
  t.link.selectRow(0);
  t.cy.elements().select();
  t.flush();
  assert.deepEqual(t.table.mutations, []);
});

test("an edge row selects the edge with the same record id", () => {
  const t = setup();
  const resolved = t.link.selectRow(2);
  assert.equal(resolved.status, "ok");
  assert.deepEqual(selectedIds(t.cy), [MENTIONS_1]);
});

// ---------------------------------------------------------------------------------------------------------------------
// 2. A graph element resolves to its row and its page
// ---------------------------------------------------------------------------------------------------------------------

test("selecting the other entity in the graph highlights its row and reports the page it is on", () => {
  // Ascending confidence, one row per page. The edge row has no confidence (0), so the order is: edge (0), the row without
  // an id (0.1), #10:1 (0.2), #13:0 (0.5), #10:0 (0.9)
  const t = setup({ orderBy: "confidence", orderDir: "asc", pageLength: 1 });
  assert.deepEqual(splitViewTableView(t.table).displayed, [2, 4, 1, 3, 0]);

  t.cy.getElementById(E2).select();
  t.flush();
  assert.deepEqual(t.log.highlights.at(-1), [1], "the row of #10:1, not the row of the other Kissimmee");
  assert.deepEqual(t.log.reveals.at(-1), { row: 1, page: 2 }, "third in the order, one row per page: page 2");

  t.cy.elements(":selected").unselect();
  t.flush();
  t.cy.getElementById(E1).select();
  t.flush();
  assert.deepEqual(t.log.highlights.at(-1), [0]);
  assert.deepEqual(t.log.reveals.at(-1), { row: 0, page: 4 }, "last in the order: page 4");
  assert.deepEqual(t.table.mutations, [], "the link read the table, it did not change it");
});

test("with a page length of 2 the same order puts the entities on pages 1 and 2", () => {
  const t = setup({ orderBy: "confidence", orderDir: "asc", pageLength: 2 });
  t.cy.getElementById(E2).select();
  t.flush();
  assert.deepEqual(t.log.reveals.at(-1), { row: 1, page: 1 });
  t.cy.elements(":selected").unselect();
  t.flush();
  t.cy.getElementById(E1).select();
  t.flush();
  assert.deepEqual(t.log.reveals.at(-1), { row: 0, page: 2 });
});

test("the page of a row follows the page length; 'all' is one page", () => {
  assert.equal(splitViewPageOf(0, 10), 0);
  assert.equal(splitViewPageOf(9, 10), 0);
  assert.equal(splitViewPageOf(10, 10), 1);
  assert.equal(splitViewPageOf(25, 10), 2);
  assert.equal(splitViewPageOf(999, -1), 0);
});

test("display positions come from the current order and the applied search", () => {
  const positions = splitViewDisplayPositions(5, [3, 0, 4]);
  assert.deepEqual(Array.from(positions), [1, -1, -1, 0, 2]);
});

// ---------------------------------------------------------------------------------------------------------------------
// 3. No counterpart / filtered out
// ---------------------------------------------------------------------------------------------------------------------

test("a graph-only neighbour (the Chunk) says it has no counterpart row", () => {
  const t = setup();
  t.cy.getElementById(CHUNK).select();
  t.flush();
  assert.deepEqual(t.log.highlights.at(-1), []);
  assert.equal(t.log.reveals.length, 0);
  assert.match(t.log.statuses.at(-1), /#11:0: no counterpart row in the table/);
});

test("a row filtered out of the table by the search is reported as filtered and the search is left alone", () => {
  // The search keeps only the rows holding "#10:0": #10:1 is in the result but not shown
  const t = setup({ search: E1 });
  assert.deepEqual(splitViewTableView(t.table).displayed, [0]);

  t.cy.getElementById(E2).select();
  t.flush();

  assert.deepEqual(t.log.highlights.at(-1), [], "nothing to highlight");
  assert.equal(t.log.reveals.length, 0, "and no page to go to");
  assert.match(t.log.statuses.at(-1), /#10:1: in the result, but not in the filtered table/);
  assert.equal(t.table.state.search, E1, "the user's search is untouched");
  assert.deepEqual(t.table.mutations, []);
});

test("with several elements selected, each is counted as shown, filtered out or without a row", () => {
  const t = setup({ search: E1 });
  t.cy.batch(() => {
    t.cy.getElementById(E1).select(); // shown
    t.cy.getElementById(E2).select(); // filtered out
    t.cy.getElementById(CHUNK).select(); // no row
  });
  t.flush();
  assert.deepEqual(t.log.highlights.at(-1), [0]);
  assert.deepEqual(t.log.reveals.at(-1), { row: 0, page: 0 });
  assert.equal(t.log.statuses.at(-1), "3 selected: 1 in the table, 1 hidden by the table's search, 1 without a row");
});

test("a row the graph does not hold reports it and selects nothing", () => {
  const t = setup();
  t.cy.getElementById(E1).select();
  t.flush();

  const resolved = t.link.selectRow(3); // #13:0 is a row, not a graph element
  assert.equal(resolved.status, "no-graph");
  assert.match(t.log.statuses.at(-1), /#13:0: no counterpart in the graph/);
  assert.deepEqual(selectedIds(t.cy), [E1], "the graph selection is not cleared by a row that has no counterpart");
  assert.equal(t.log.selectCalls, 0);
});

test("a row without a record id is never matched by position or name", () => {
  const t = setup();
  const resolved = t.link.selectRow(4);
  assert.equal(resolved.status, "no-rid");
  assert.deepEqual(selectedIds(t.cy), []);
  assert.match(t.log.statuses.at(-1), /no record id/);
});

test("rows sharing a record id are all highlighted", () => {
  const records = [{ "@rid": E1 }, { "@rid": E2 }, { "@rid": E1 }];
  const index = splitViewBuildRidIndex(records);
  assert.deepEqual(splitViewRowsOf(index, E1), [0, 2]);
  assert.deepEqual(splitViewRowsOf(index, E2), [1]);
  assert.deepEqual(splitViewRowsOf(index, "#99:9"), []);

  const positions = splitViewDisplayPositions(3, [2, 1, 0]);
  const resolved = splitViewResolveGraphSelection(index, positions, 20, [E1]);
  assert.deepEqual(resolved.highlight, [0, 2]);
  assert.deepEqual(resolved.reveal, { row: 2, page: 0 }, "the first of them in display order");
});

// ---------------------------------------------------------------------------------------------------------------------
// 4. Re-entrancy
// ---------------------------------------------------------------------------------------------------------------------

test("a selection made from the table does not bounce back to the table", () => {
  const t = setup();
  t.link.selectRow(1);

  // The table-driven select raised the graph's select events; none of them reached the link
  assert.equal(t.queue.length, 0, "no graph-to-table update was scheduled");
  assert.equal(t.log.highlights.length, 1, "the table was highlighted once, by the row's own selection");
  assert.equal(t.log.reveals.length, 0, "and not scrolled again");
  assert.deepEqual(selectedIds(t.cy), [E2]);

  // The guard is released: the user selecting in the graph afterwards is handled
  t.cy.elements(":selected").unselect();
  t.flush();
  t.cy.getElementById(E1).select();
  assert.equal(t.queue.length, 1);
  t.flush();
  assert.deepEqual(t.log.highlights.at(-1), [0]);
});

test("a failure while linking releases the guard", () => {
  const t = setup();
  const failing = () => {
    throw new Error("boom");
  };
  const original = t.host.selectInGraph;
  t.host.selectInGraph = failing;
  assert.throws(() => t.link.selectRow(0), /boom/);
  assert.equal(t.link.isLinking(), false);

  t.host.selectInGraph = original;
  assert.equal(t.link.selectRow(0).status, "ok");
});

test("a box selection raises one update, not one per element", () => {
  const t = setup();
  t.cy.batch(() => t.cy.nodes().select());
  assert.equal(t.queue.length, 1);
  t.flush();
  assert.equal(t.log.highlights.length, 1);
});

test("clearing the graph selection clears the highlight", () => {
  const t = setup();
  t.cy.getElementById(E1).select();
  t.flush();
  assert.deepEqual(t.log.highlights.at(-1), [0]);
  t.cy.elements().unselect();
  t.flush();
  assert.deepEqual(t.log.highlights.at(-1), []);
  assert.equal(t.log.statuses.at(-1), "");
});

test("nothing is linked while the split view is off", () => {
  const t = setup();
  t.host.active = false;
  assert.equal(t.link.selectRow(0), null);
  t.cy.getElementById(E1).select();
  assert.equal(t.queue.length, 0);
  assert.equal(t.log.highlights.length, 0);
});

// ---------------------------------------------------------------------------------------------------------------------
// When the split view is offered
// ---------------------------------------------------------------------------------------------------------------------

test("the split view needs graph elements and rows that carry a record id", () => {
  const full = fixtureResult();
  assert.equal(splitViewAvailable(full), true);
  assert.equal(splitViewAvailable(null), false);
  assert.equal(splitViewAvailable({ vertices: [], edges: [], records: full.records }), false, "rows only: nothing to show in the graph");
  assert.equal(splitViewAvailable({ vertices: full.vertices, edges: [], records: [] }), false, "graph only: no row to link");
  assert.equal(splitViewAvailable({ vertices: full.vertices, edges: [], records: [{ name: "x" }, { "@rid": 5 }] }), false, "rows without a record id");
  assert.equal(splitViewAvailable({ vertices: [], edges: full.edges, records: full.records }), true, "edges alone are graph elements");
});

test("the index of rows has one entry per record and no entry for a row without an id", () => {
  const index = splitViewBuildRidIndex(fixtureResult().records);
  assert.equal(index.rids.length, 5);
  assert.deepEqual(index.rids, [E1, E2, MENTIONS_1, "#13:0", null]);
});

// ---------------------------------------------------------------------------------------------------------------------
// The graph follows the size of its pane
// ---------------------------------------------------------------------------------------------------------------------

test("fitting the graph to its pane resizes the canvas and fits the viewport, nothing else", () => {
  const calls = [];
  globalThis.globalCy = {
    resize: () => calls.push("resize"),
    elements: () => ({ length: 3 }),
    fit: (eles, padding) => calls.push("fit:" + eles + ":" + padding),
    layout: () => calls.push("layout"),
    nodes: () => calls.push("nodes"),
  };
  globalThis.document = { getElementById: () => ({ clientWidth: 480 }) };
  try {
    splitViewFitGraph();
    assert.deepEqual(calls, ["resize", "fit:undefined:" + SPLIT_VIEW_FIT_PADDING], "no layout, and the nodes are not touched");

    calls.length = 0;
    globalThis.document = { getElementById: () => ({ clientWidth: 0 }) };
    splitViewFitGraph();
    assert.deepEqual(calls, [], "a pane that is not on screen has no size to fit to");
  } finally {
    delete globalThis.globalCy;
    delete globalThis.document;
  }
});
