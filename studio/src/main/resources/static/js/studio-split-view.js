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

/*
 * Split view of the query result: the Table and the Graph side by side, linked through the record id.
 *
 * Both panes are the ordinary ones (renderTable() and renderGraph(), the one Cytoscape instance): the mode only lays
 * them out next to each other and wires the selection of one to the other. The link is keyed on the record id and on
 * nothing else, never on the position of a row or on a display name: two vertices called alike are two different rows.
 *
 * The first half of the file is pure (no DOM, no globals): the lookups between a record id, a table row and a graph
 * element, and the classification of a selection (shown / hidden by the table's search / not in the table). The
 * controller (createSplitViewLink) holds the re-entrancy guard and talks to the outside through a small `host`
 * object. The rest is the thin DOM wiring, which is the only part that reads the globals.
 */

var SPLIT_VIEW_ROW_CLASS = "split-view-row";

// Space kept around the graph when it is fitted to its pane
var SPLIT_VIEW_FIT_PADDING = 30;

var SPLIT_VIEW_NO_ROWS = [];

/** A record id as a result carries it: "#12:0", or "#12:-1/3:4" for a lightweight edge. */
function splitViewIsRid(value) {
  return typeof value === "string" && value.charAt(0) === "#" && value.length > 1;
}

/**
 * The split view needs something to show on both sides and something to link them: graph elements, and rows that carry
 * a record id.
 */
function splitViewAvailable(result) {
  if (result == null) return false;
  const hasGraph = (result.vertices != null && result.vertices.length > 0) || (result.edges != null && result.edges.length > 0);
  if (!hasGraph || result.records == null) return false;
  for (let i = 0; i < result.records.length; i++) {
    const row = result.records[i];
    if (row != null && splitViewIsRid(row["@rid"])) return true;
  }
  return false;
}

/**
 * Index of the rows of a table by record id. The table is built from the records in order, so the position in `records`
 * is the row index DataTables hands out (it does not change with sorting or filtering); it is only ever used as that
 * handle, the lookup itself is by record id.
 *
 * `rows` maps a record id to the row index, or to an array of row indexes when several rows carry the same id.
 */
function splitViewBuildRidIndex(records) {
  const rids = new Array(records.length);
  const rows = new Map();
  for (let i = 0; i < records.length; i++) {
    const row = records[i];
    const rid = row != null && splitViewIsRid(row["@rid"]) ? row["@rid"] : null;
    rids[i] = rid;
    if (rid == null) continue;
    const known = rows.get(rid);
    if (known === undefined) rows.set(rid, i);
    else if (typeof known === "number") rows.set(rid, [known, i]);
    else known.push(i);
  }
  return { rids: rids, rows: rows };
}

/** The row indexes carrying `rid`, as an array (empty when none). */
function splitViewRowsOf(index, rid) {
  const known = index.rows.get(rid);
  if (known === undefined) return SPLIT_VIEW_NO_ROWS;
  return typeof known === "number" ? [known] : known;
}

/**
 * Display position of every row: `positions[rowIndex]` is where the row stands in the table as the user sees it (sorted,
 * and without the rows the search filters out), or -1 when the search hides it.
 *
 * `displayed` is the list of row indexes in display order.
 */
function splitViewDisplayPositions(totalRows, displayed) {
  const positions = new Int32Array(totalRows).fill(-1);
  for (let i = 0; i < displayed.length; i++) positions[displayed[i]] = i;
  return positions;
}

/** The page (0-based) a display position falls on; a page length of 0 or less (DataTables' "all") is one page. */
function splitViewPageOf(position, pageLength) {
  return pageLength > 0 ? Math.floor(position / pageLength) : 0;
}

/**
 * What a selection of graph elements means for the table.
 *
 *   highlight  row indexes to mark (every visible row of every selected element)
 *   reveal     the first of them in display order, with its page, or null when none is visible
 *   visible    number of selected elements with at least one visible row
 *   filtered   number of selected elements that have rows, all hidden by the table's search
 *   absent     number of selected elements with no row at all (a neighbour the query did not return as a row)
 *   message    the status line
 */
function splitViewResolveGraphSelection(index, positions, pageLength, rids) {
  const highlight = [];
  let reveal = null;
  let firstPosition = -1;
  let visible = 0;
  let filtered = 0;
  let absent = 0;

  for (let i = 0; i < rids.length; i++) {
    const rows = splitViewRowsOf(index, rids[i]);
    if (rows.length === 0) {
      absent++;
      continue;
    }
    let shown = false;
    for (let r = 0; r < rows.length; r++) {
      const position = positions[rows[r]];
      if (position < 0) continue;
      shown = true;
      highlight.push(rows[r]);
      if (firstPosition < 0 || position < firstPosition) {
        firstPosition = position;
        reveal = { row: rows[r], page: splitViewPageOf(position, pageLength) };
      }
    }
    if (shown) visible++;
    else filtered++;
  }

  return { highlight: highlight, reveal: reveal, visible: visible, filtered: filtered, absent: absent, message: splitViewGraphMessage(rids, visible, filtered, absent) };
}

function splitViewGraphMessage(rids, visible, filtered, absent) {
  if (rids.length === 0) return "";
  if (rids.length === 1) {
    if (visible === 1) return rids[0] + ": row highlighted in the table";
    if (filtered === 1) return rids[0] + ": in the result, but not in the filtered table (the table's search hides it)";
    return rids[0] + ": no counterpart row in the table (the query returned it only as a graph element)";
  }
  return rids.length + " selected: " + visible + " in the table, " + filtered + " hidden by the table's search, " + absent + " without a row";
}

/** What a click on table row `rowIndex` means for the graph. `cy` is the Cytoscape instance. */
function splitViewResolveRow(index, cy, rowIndex) {
  const rid = rowIndex >= 0 && rowIndex < index.rids.length ? index.rids[rowIndex] : null;
  if (rid == null) return { status: "no-rid", rid: null, element: null, rows: SPLIT_VIEW_NO_ROWS };
  const element = cy.getElementById(rid);
  if (element.empty()) return { status: "no-graph", rid: rid, element: null, rows: splitViewRowsOf(index, rid) };
  return { status: "ok", rid: rid, element: element, rows: splitViewRowsOf(index, rid) };
}

/** The rows of a DataTables API as the user sees them: row indexes in display order, and the page length. */
function splitViewTableView(api) {
  return {
    displayed: api.rows({ order: "current", search: "applied" }).indexes().toArray(),
    pageLength: api.page.len(),
  };
}

/**
 * The two-way link. `host`:
 *
 *   isActive()            whether the split view is on
 *   getCy()               the Cytoscape instance, or null
 *   getIndex()            the record id index of the rendered table, or null
 *   getTable()            the DataTables API of the rendered table, or null
 *   selectInGraph(cy, el) selects `el` alone in the graph
 *   centerOn(el)          brings `el` to the middle of the graph, without a layout
 *   highlightRows(rows)   marks these row indexes in the table (an empty array clears the marks)
 *   revealRow(row, page)  shows the page of the table that holds the row
 *   setStatus(text)       the status line
 *
 * Selecting in one pane selects in the other, which would select back: `linking` is set for the length of a
 * programmatic change, and every event it raises is dropped.
 */
function createSplitViewLink(host) {
  let linking = false;

  return {
    isLinking: function () {
      return linking;
    },

    isActive: function () {
      return host.isActive();
    },

    /** A row of the table was selected: select the graph element with the same record id. */
    selectRow: function (rowIndex) {
      if (linking || !host.isActive()) return null;
      const index = host.getIndex();
      const cy = host.getCy();
      if (index == null || cy == null) return null;

      const resolved = splitViewResolveRow(index, cy, rowIndex);
      linking = true;
      try {
        if (resolved.status === "ok") {
          host.selectInGraph(cy, resolved.element);
          host.centerOn(resolved.element);
          host.highlightRows(resolved.rows);
          host.setStatus(resolved.rid + ": selected in the graph");
        } else if (resolved.status === "no-graph") {
          host.highlightRows(resolved.rows);
          host.setStatus(resolved.rid + ": no counterpart in the graph (the query returned it only as a row)");
        } else {
          host.highlightRows([rowIndex]);
          host.setStatus("This row has no record id, so it cannot be linked to the graph");
        }
      } finally {
        linking = false;
      }
      return resolved;
    },

    /** The selection of the graph changed: highlight the rows with the same record ids. */
    graphSelectionChanged: function () {
      if (linking || !host.isActive()) return null;
      const index = host.getIndex();
      const cy = host.getCy();
      const table = host.getTable();
      if (index == null || cy == null || table == null) return null;

      const rids = cy
        .elements(":selected")
        .map(function (element) {
          return element.id();
        });

      let resolved;
      if (rids.length === 0) resolved = { highlight: SPLIT_VIEW_NO_ROWS, reveal: null, message: "" };
      else {
        const view = splitViewTableView(table);
        resolved = splitViewResolveGraphSelection(index, splitViewDisplayPositions(index.rids.length, view.displayed), view.pageLength, rids);
      }

      linking = true;
      try {
        host.highlightRows(resolved.highlight);
        if (resolved.reveal != null) host.revealRow(resolved.reveal.row, resolved.reveal.page);
        host.setStatus(resolved.message);
      } finally {
        linking = false;
      }
      return resolved;
    },
  };
}

/**
 * Listens to the selection of `cy` and tells `link`. A box selection raises one event per element: they are folded into
 * one call, made by `schedule` (a timer in the page). Changes made by the link itself are dropped.
 */
function splitViewBindGraph(cy, link, schedule) {
  let pending = false;
  cy.on("select unselect", function () {
    if (pending || link.isLinking() || !link.isActive()) return;
    pending = true;
    schedule(function () {
      pending = false;
      link.graphSelectionChanged();
    });
  });
}

// ---------------------------------------------------------------------------------------------------------------------
// DOM wiring
// ---------------------------------------------------------------------------------------------------------------------

var splitViewActive = false;
var splitViewIndex = null;
var splitViewTableResult = null;
var splitViewHighlighted = new Set();
var splitViewKeepTable = false;
var splitViewDrawBound = false;

var splitViewLink = createSplitViewLink({
  isActive: function () {
    return splitViewActive;
  },
  getCy: function () {
    return globalCy;
  },
  getIndex: function () {
    return splitViewIndex;
  },
  getTable: function () {
    return $.fn.dataTable.isDataTable("#result") ? $("#result").DataTable() : null;
  },
  selectInGraph: function (cy, element) {
    // Selecting from the table must not pop the record editor over the graph: the user is working in the table
    const panel = globalEnableElementPanel;
    globalEnableElementPanel = false;
    try {
      cy.elements(":selected").unselect();
      element.select();
    } finally {
      globalEnableElementPanel = panel;
    }
  },
  centerOn: function (element) {
    // Pan only: no layout and no change to the positions or the pins
    globalCy.animate({ center: { eles: element }, duration: 200 });
  },
  highlightRows: function (rows) {
    splitViewBindDraw();
    splitViewHighlighted = new Set(rows);
    splitViewApplyHighlight();
  },
  revealRow: function (row, page) {
    const table = $("#result").DataTable();
    if (table.page() !== page) table.page(page).draw("page");
    const node = table.row(row).node();
    if (node != null && node.scrollIntoView) node.scrollIntoView({ block: "nearest" });
  },
  setStatus: function (text) {
    $("#splitViewStatus").text(text);
  },
});

/** Called by renderTable(): the table is being rebuilt from globalResultset.records, so the index is rebuilt with it. */
function splitViewTableRendered() {
  splitViewTableResult = globalResultset;
  splitViewIndex = splitViewBuildRidIndex(globalResultset.records);
  splitViewHighlighted = new Set();
  splitViewDrawBound = false;
}

/** Re-applies the marks when the table draws another page, so a highlighted row shows as such wherever the user pages to. */
function splitViewBindDraw() {
  if (splitViewDrawBound || !$.fn.dataTable.isDataTable("#result")) return;
  $("#result").DataTable().on("draw.dt", splitViewApplyHighlight);
  splitViewDrawBound = true;
}

/** Marks the highlighted rows of the page on show (a DataTable creates a row's node when its page is first drawn). */
function splitViewApplyHighlight() {
  if (!$.fn.dataTable.isDataTable("#result")) return;
  $("#result")
    .DataTable()
    .rows({ page: "current" })
    .every(function () {
      const node = this.node();
      if (node != null) node.classList.toggle(SPLIT_VIEW_ROW_CLASS, splitViewHighlighted.has(this.index()));
    });
}

/** Whether the rendered table is the one of the current result (and so its index can be trusted). */
function splitViewTableCurrent() {
  return (
    splitViewIndex != null &&
    splitViewTableResult === globalResultset &&
    globalResultset != null &&
    splitViewIndex.rids.length === globalResultset.records.length &&
    $.fn.dataTable.isDataTable("#result")
  );
}

/** Shows the button only when the current result can be shown in both panes. */
function splitViewRefreshButton() {
  $("#split-view-toggle").toggle(splitViewAvailable(globalResultset));
}

/**
 * Gives the graph the size of its pane and fits it in view. Only the viewport (pan and zoom) changes: the positions of the
 * nodes, and so the pins, are left as they are. A pane that is not on screen has no size to fit to and is skipped.
 */
function splitViewFitGraph() {
  if (globalCy == null) return;
  const container = document.getElementById("graph");
  if (container == null || container.clientWidth === 0) return;
  globalCy.resize();
  if (globalCy.elements().length > 0) globalCy.fit(undefined, SPLIT_VIEW_FIT_PADDING);
}

var splitViewResizeObserver = null;
var splitViewFitTimer = null;

/**
 * The size of the graph pane changes with the window and with the table next to it: while the split view is on, the graph
 * follows. One observer for the page, folding a burst of resizes into one fit.
 */
function splitViewObserveGraph() {
  if (splitViewResizeObserver != null || typeof ResizeObserver === "undefined") return;
  const container = document.getElementById("graph");
  if (container == null) return;
  splitViewResizeObserver = new ResizeObserver(function () {
    if (!splitViewActive) return;
    clearTimeout(splitViewFitTimer);
    splitViewFitTimer = setTimeout(splitViewFitGraph, 50);
  });
  splitViewResizeObserver.observe(container);
}

/** Makes sure both panes show the current result, without rebuilding one that already does. */
function splitViewEnsureRendered() {
  if (!splitViewTableCurrent()) renderTable();
  if (globalCy == null) renderGraph();
  splitViewObserveGraph();
  splitViewFitGraph();
}

function splitViewSetMode(active) {
  splitViewActive = active;
  $("#queryResultPanes").toggleClass("split-view-on", active);
  $("#split-view-toggle").toggleClass("split-on", active).attr("aria-pressed", active ? "true" : "false");
  $("#splitViewStatus")
    .toggle(active)
    .text(active ? "Select a row or a graph element: the other side follows" : "");
}

function toggleSplitView() {
  if (splitViewActive) splitViewLeave();
  else splitViewEnter();
}

function splitViewEnter() {
  if (!splitViewAvailable(globalResultset)) return;

  const activeTab = $("#tabs-command .active").attr("id");

  // Coming from a tab that is neither of the two, the Table becomes the active one; the Table's own tab handler must not
  // rebuild the table that is about to be shown
  splitViewSetMode(true);
  if (activeTab !== "tab-table-sel" && activeTab !== "tab-graph-sel") {
    splitViewKeepTable = true;
    globalActivateTab("tab-table");
  }
  splitViewEnsureRendered();
}

/** Back to the single pane of the active tab; the result, the graph and the table (sort, search, page) stay as they are. */
function splitViewLeave() {
  if (!splitViewActive) return;
  splitViewSetMode(false);
  splitViewHighlighted = new Set();
  splitViewApplyHighlight();
  splitViewFitGraph();
  // The pane of the single view settles after this call returns: fit again once it has
  setTimeout(splitViewFitGraph, 0);
}

/**
 * Called when a result tab is clicked while the split view is on: the view is left, and the Table's tab handler keeps the
 * table that is already there instead of rebuilding it.
 */
function splitViewTabClicked() {
  if (!splitViewActive) return;
  splitViewKeepTable = splitViewTableCurrent();
  splitViewLeave();
}

/** Used by the tab handler: whether the table is to be kept as it is, once. */
function splitViewConsumeKeepTable() {
  const keep = splitViewKeepTable && splitViewTableCurrent();
  splitViewKeepTable = false;
  return keep;
}

/** Called when a command returned a new result. */
function splitViewResultChanged() {
  splitViewRefreshButton();
  if (!splitViewActive) return;
  if (!splitViewAvailable(globalResultset)) {
    splitViewLeave();
    return;
  }
  splitViewEnsureRendered();
  $("#splitViewStatus").text("Select a row or a graph element: the other side follows");
}

/** Wires the selection of the graph of the current Cytoscape instance (called from initGraph()). */
function splitViewAttachGraph() {
  splitViewBindGraph(globalCy, splitViewLink, function (fn) {
    setTimeout(fn, 0);
  });
}

// A click on a row selects the graph element with the same record id. The RID links keep opening the record editor: a
// click on a link (or any control inside a cell) is not a click on the row. Delegated on the document, so the handler
// outlives the table, which renderTable() destroys and rebuilds.
if (typeof document !== "undefined")
  $(document).on("click.splitView", "#result tbody tr", function (event) {
    if (!splitViewActive) return;
    if ($(event.target).closest("a, button, input, select, textarea").length > 0) return;
    if (!$.fn.dataTable.isDataTable("#result")) return;
    const rowIndex = $("#result").DataTable().row(this).index();
    if (rowIndex === undefined) return;
    splitViewLink.selectRow(rowIndex);
  });
