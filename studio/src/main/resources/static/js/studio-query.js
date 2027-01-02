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

// Initialize Bootstrap 5 tooltips
document.querySelectorAll('[data-toggle="tooltip"]').forEach(function(el) {
  new bootstrap.Tooltip(el);
});

var editor = null;
var historyNavIndex = -1;
var historyNavBuffer = "";

function getFilteredHistory() {
  let queryHistory = getQueryHistory();
  // THE STORED ENTRIES CARRY THE RAW NAME (ISSUE #6830), SO THE ARROW-KEY NAVIGATION COMPARES AGAINST THE RAW NAME TOO
  let database = getCurrentDatabase();
  let filtered = [];
  for (let i = 0; i < queryHistory.length; i++) {
    let q = queryHistory[i];
    if (q != null && q.d == database && q.l != null && q.c != null)
      filtered.push(q);
  }
  return filtered;
}

function historyPrevious() {
  let filtered = getFilteredHistory();
  if (filtered.length == 0) return;

  // Save current input when starting navigation
  if (historyNavIndex == -1)
    historyNavBuffer = editor.getValue();
  if (historyNavIndex < filtered.length - 1) {
    historyNavIndex++;
    let q = filtered[historyNavIndex];
    setEditorLanguage(q.l);
    editor.setValue(q.c);
    editor.setCursor(editor.lineCount(), 0);
    queryTabMarkClean();
  }
}

function historyNext() {
  if (historyNavIndex == -1) return;
  let filtered = getFilteredHistory();
  if (historyNavIndex > 0) {
    historyNavIndex--;
    let q = filtered[historyNavIndex];
    setEditorLanguage(q.l);
    editor.setValue(q.c);
    editor.setCursor(editor.lineCount(), 0);
    queryTabMarkClean();
  } else {
    historyNavIndex = -1;
    editor.setValue(historyNavBuffer);
    editor.setCursor(editor.lineCount(), 0);
  }
}

function resetHistoryNavigation() {
  historyNavIndex = -1;
  historyNavBuffer = "";
}

// The editor's Run button.
function runQueryFromEditor() {
  resetHistoryNavigation();
  executeCommand();
}

// The editor's "Add to graph" button: runs the query like Run, but adds its result to the graph on the canvas.
function addQueryToGraph() {
  resetHistoryNavigation();
  appendQueryToGraph();
}

function clearQuery() {
  if (editor == null) return;
  if (editor.getValue() === "") {
    editor.focus();
    return;
  }
  editor.setValue("");
  editor.setCursor(0, 0);
  resetHistoryNavigation();
  editor.focus();
}

function initQuery() {
  document.querySelectorAll('[data-toggle="tooltip"]').forEach(function(el) {
    new bootstrap.Tooltip(el);
  });

  $('a[data-toggle="tab"]').on("shown.bs.tab", function (e) {
    let activeTab = $("#tabs-command .active").attr("id");
    let keepTable = splitViewConsumeKeepTable();
    if (!(activeTab == "tab-table-sel" && keepTable)) queryViewRender(activeTab);

    updateGraphAppendButton();
    if ($(e.target).closest("#tabs-command").length > 0 && activeTab != null)
      globalStorageSave("query.tab", activeTab);
  });

  $('#tabs-command a[data-toggle="tab"]').on("click.splitView", splitViewTabClicked);

  $("#inputLanguage").change(function () {
    editor.setOption("mode", getEditorMode());
    vecLanguageChanged();
    chartLanguageChanged();
    updateGraphAppendButton();
  });

  $(".dropdown-menu").on("click.bs.dropdown", function (e) {
    e.stopPropagation();
    e.preventDefault();
  });

  $("#jsonToClipboard").off("click").on("click", async function(e) {
    e.preventDefault();
    const text = $("#resultJson").val() || $("#resultJson").text();
    try {
      await copyTextToClipboard(text);
      globalNotify("Content", "successfully copied in the clipboard", "success");
    } catch (err) {
      globalNotify("Error", "Failed to copy to clipboard", "danger");
    }
  });

  renderCodeEditor();
  loadFunctionReference();
  initSidebarPanels();
  populateQuerySidebar();

  let savedQueryTab = globalStorageLoad("query.tab", null);
  if (savedQueryTab != null && savedQueryTab != "tab-table-sel" && $("#" + savedQueryTab).length > 0)
    $("#" + savedQueryTab).tab("show");

  executeCommand();

  var dbPar = getURLParameter("db");
  if (dbPar != null && dbPar != "null") setCurrentDatabase(dbPar);

  var limitPar = getURLParameter("limit");
  if (limitPar != null && limitPar != "null") {
    if (limitPar != "20" && limitPar != "100" && limitPar != "500" && limitPar != "-1") {
      var sanitizedLimitPar = escapeHtml(limitPar);
      $("#inputLimit").append("<option value='" + sanitizedLimitPar + "' selected='selected'>" + sanitizedLimitPar + "</option>");
    }
    $("#inputLimit").val(escapeHtml(limitPar));
  }

  $(document).on("databaseChanged", function (e, dbName) {
    if (dbName) {
      globalStorageSave("database.current", dbName);
      updateGraphAppendButton();
      resetHistoryNavigation();
      displaySchema();
      displayDatabaseSettings();
      // Refresh active sidebar panel on database change
      refreshActiveSidebarPanel();
      // Reload timeseries types if on that tab
      if (typeof tsLoadTypes === "function")
        tsLoadTypes();
    }
  });
}

function renderCodeEditor() {
  // Dispose any previous CodeMirror instance before creating a new one. initQuery()
  // (and therefore renderCodeEditor()) runs on every login, so without this a fresh
  // CodeMirror wrapper div would be stacked on top of the old one at each re-login
  // (see issue #4893). toTextArea() removes the wrapper and restores the original
  // hidden <textarea id="inputCommand"> so fromTextArea() below can run cleanly again.
  if (editor != null) {
    editor.toTextArea();
    editor = null;
  }

  editor = CodeMirror.fromTextArea(document.getElementById("inputCommand"), {
    mode: getEditorMode(),
    lineWrapping: true,
    indentWithTabs: false,
    smartIndent: true,
    lineNumbers: true,
    matchBrackets: true,
    autofocus: true,
    viewportMargin: Infinity,
    theme: "neo",
  });

  editor.addKeyMap({
    "Ctrl-Enter": function (cm) {
      resetHistoryNavigation();
      executeCommand();
    },
    "Cmd-Enter": function (cm) {
      resetHistoryNavigation();
      executeCommand();
    },
    "Ctrl-Up": function (cm) { historyPrevious(); },
    "Ctrl-Down": function (cm) { historyNext(); },
    "Cmd-Up": function (cm) { historyPrevious(); },
    "Cmd-Down": function (cm) { historyNext(); },
    "Alt-/": function (cm) {
      CodeMirror.showHint(cm, arcadedbHint, { completeSingle: false });
    },
    "Ctrl-Space": function (cm) {
      CodeMirror.showHint(cm, arcadedbHint, { completeSingle: false });
    }
  });

  installEditorFocusRelease(editor);

  // HISTORY, SAVED QUERIES AND REPLAY SET THE EDITOR TEXT: THE INDEX SEARCH FORM FOLLOWS IT
  editor.on("change", function () {
    queryErrorClear();
    vecLoadFormFromEditor();
    // The dot on the tab that has an edit not yet run or saved
    const tab = queryActiveTab();
    if (tab != null && !queryTabs.restoring) queryTabsRefreshBadges(tab);
  });

  editor.on("inputRead", function (cm, event) {
    if (event.origin !== "+input")
      return;
    var cur = cm.getCursor();
    var line = cm.getLine(cur.line);
    var end = cur.ch;
    var start = end;
    while (start > 0 && /[\w._]/.test(line.charAt(start - 1)))
      start--;
    if (end - start >= 2)
      CodeMirror.showHint(cm, arcadedbHint, { completeSingle: false });
  });

  setTimeout(function () { editor.refresh(); }, 1);

  // A new editor is a new session: login, and every login after a logout, starts from a blank Query 1
  resetQueryTabs();
}

// Keyboard exit from the query editor (issue #15381, WCAG 2.1.2 "No Keyboard Trap"). Tab indents inside the editor,
// so on its own it can never move focus on. Escape arms a release instead: the next Tab or Shift-Tab is left to the
// browser, which moves focus to the next or previous control in the page's own order. Any other key, or leaving the
// editor, disarms it, so typing after an Escape keeps Tab indenting. An Escape that closes the autocomplete popup only
// closes the popup. The input field is described by #queryEditorKeyboardHint, which tells screen reader users the key.
function installEditorFocusRelease(cm) {
  cm.state.focusReleaseArmed = false;
  cm.on("keydown", editorFocusReleaseKeydown);
  cm.on("blur", function (cm) {
    cm.state.focusReleaseArmed = false;
  });
  cm.getInputField().setAttribute("aria-describedby", "queryEditorKeyboardHint");
}

function editorFocusReleaseKeydown(cm, e) {
  // Registered as a CodeMirror "keydown" handler, which runs before the key maps (show-hint's included): setting
  // codemirrorIgnore makes CodeMirror skip the event and leaves the browser's default Tab focus move in place.
  if (e.key === "Escape") {
    // An open popup takes this Escape to close itself. A completion whose prefix matched nothing stays active with no
    // popup, and so with no Escape binding of its own: close it here, or it would block the release until the next
    // non-matching keystroke.
    var completion = cm.state.completionActive;
    if (completion && completion.widget) {
      cm.state.focusReleaseArmed = false;
      return;
    }
    if (completion)
      completion.close();
    cm.state.focusReleaseArmed = true;
    return;
  }
  if (e.key === "Shift")
    return;
  if (e.key === "Tab" && cm.state.focusReleaseArmed && !e.ctrlKey && !e.altKey && !e.metaKey)
    e.codemirrorIgnore = true;
  cm.state.focusReleaseArmed = false;
}

function getEditorMode() {
  let language = $("#inputLanguage").val();
  let mime = null;
  if (vecModeForLanguage(language) != null) mime = "application/json";
  else if (chartIsPromQL(language)) mime = "text/plain";
  if (language == "sql") mime = "arcadedb-sql";
  else if (language == "sqlScript") mime = "arcadedb-sql";
  else if (language == "cypher") mime = "application/x-cypher-query";
  else if (language == "opencypher") mime = "application/x-cypher-query";
  else if (language == "gremlin") mime = "sql";
  else if (language == "mongodb") mime = "application/json";
  else if (language == "graphql") mime = "application/json";
  else if (language == "redis") mime = "text/plain";
  return mime;
}

// A query the server cannot parse is shown under the editor, with the failing token marked in the editor, instead of
// only in a toast. The server says where the grammar failed in "position" ({line, column, length}, in every mode: it names
// nothing but a place in the query), and what it says about it in "detail" only outside production mode (it can carry
// engine internals), so without it the panel says that the details are hidden. Only a failure of the grammar has a
// position: a command that parsed and was then refused is not a syntax error and keeps its toast.
var queryErrorMark = null;
var queryErrorLine = null;

// Where the executed text starts in the editor: a selection is run on its own, so the positions the server reports are
// relative to it. The generation says which text was run: an edit that lands while the request is in flight moves it.
function queryErrorOrigin(command) {
  var origin = { line: 0, ch: 0, generation: editor != null ? editor.changeGeneration() : 0 };
  if (editor != null && command !== editor.getValue()) {
    var from = editor.getCursor("from");
    origin.line = from.line;
    origin.ch = from.ch;
  }
  return origin;
}

// "line 2:0" (OpenCypher) or "line 1, column 24" (SQL): the line is 1-based, the column 0-based
var QUERY_ERROR_AT = /line (\d+)(?::|,\s*column\s*)(\d+)/i;

// The message of a parsing failure without what the panel already shows: the title says where it is, and SQL repeats the
// statement and a caret under the position after the message, which the editor shows too.
function queryErrorMessage(detail, at, failingLine) {
  if (at != null && failingLine != null && failingLine.trim() !== "") {
    var echo = detail.indexOf(failingLine, at.index + at[0].length);
    if (echo > 0) detail = detail.substring(0, echo);
  }
  return detail.replace(/^(?:SQL )?syntax error at line \d+(?::\d+|,\s*column\s*\d+)\s*[-:]\s*/i, "").replace(/\s+-> \w+Exception$/, "").trim();
}

// The position and message of a syntax error in an error body, or null when the body is not one. The line is 0-based, the
// column and the length are in code points (the parser's unit) and the message is null where the server conceals it.
function queryParsingFailure(responseText, command) {
  var json;
  try {
    json = JSON.parse(responseText);
  } catch (e) {
    return null;
  }
  if (json == null || typeof json !== "object") return null;

  var detail = json.detail == null ? null : String(json.detail);
  var at = detail != null ? QUERY_ERROR_AT.exec(detail) : null;
  var position = json.position;
  var failure = { message: null, line: -1, ch: -1, length: 1 };

  if (position != null && Number.isInteger(position.line) && Number.isInteger(position.column) && position.line > 0 && position.column >= 0) {
    failure.line = position.line - 1;
    failure.ch = position.column;
    failure.length = Math.max(1, Number.isInteger(position.length) ? position.length : 1);
  } else if (!("position" in json) && at != null && typeof json.exception === "string" && /\.Command(SQL)?ParsingException$/.test(json.exception)) {
    // A server that predates "position" (the leader of a cluster that is being upgraded) says it only in the message. One that
    // sends "position": null has dropped it on purpose (the failure is in a statement a procedure runs from a string): the
    // message then names a place in that text, not in the editor
    failure.line = parseInt(at[1], 10) - 1;
    failure.ch = parseInt(at[2], 10);

    var failing = (command || "").split("\n")[failure.line];
    var token = /input '([^']+)'/.exec(detail);
    if (token != null && failing != null && failing.substr(failure.ch, token[1].length) === token[1]) failure.length = token[1].length;
  } else return null;

  if (detail != null) failure.message = queryErrorMessage(detail, at, (command || "").split("\n")[failure.line]);
  return failure;
}

// The UTF-16 index in `text` of its `codePoints`-th code point: the parser counts code points, CodeMirror UTF-16 units
function queryErrorUnits(text, codePoints) {
  var i = 0;
  for (var n = 0; n < codePoints && i < text.length; n++) i += text.codePointAt(i) > 0xffff ? 2 : 1;
  return i;
}

// The marks of the editor, not the panel: two failures that arrive without an edit in between leave the handles of the first
function queryErrorClearMarks() {
  if (queryErrorMark != null) queryErrorMark.clear();
  if (queryErrorLine != null && editor != null) editor.removeLineClass(queryErrorLine, "background", "query-error-line");
  queryErrorMark = null;
  queryErrorLine = null;
}

function queryErrorClear() {
  queryErrorClearMarks();
  $("#queryError").hide();
}

function queryErrorMarkEditor(failure, origin, command) {
  queryErrorClearMarks();
  var line = failure.line + origin.line;
  if (failure.line < 0 || line >= editor.lineCount()) return;

  // The position is relative to the text that was run: its first line starts at origin.ch of the editor's line
  var run = (command || "").split("\n")[failure.line] || "";
  var start = queryErrorUnits(run, failure.ch);
  // At the end of the input there is no token: the last character is marked
  var units = Math.max(1, queryErrorUnits(run.substring(start), failure.length));
  var shift = failure.line === 0 ? origin.ch : 0;
  // Not past what was run on that line: a selection ends before the rest of the editor's line, which is not part of the query
  var text = editor.getLine(line);
  var end = Math.min(shift + run.length, text.length);
  var from = Math.min(start + shift, Math.max(end - 1, 0));
  // The clamp to the last character can land on the second half of a supplementary one: the mark takes the whole of it
  var second = text.charCodeAt(from);
  if (from > 0 && second >= 0xdc00 && second <= 0xdfff) {
    from -= 1;
    units = Math.max(units, 2);
  }
  var to = Math.min(from + units, end);
  if (to > from) queryErrorMark = editor.markText({ line: line, ch: from }, { line: line, ch: to }, { className: "query-error-mark" });
  // The handle follows the line when text above it is deleted, and the change handler clears it after the edit is applied
  queryErrorLine = editor.addLineClass(line, "background", "query-error-line");
}

function queryErrorShow(responseText, command, origin) {
  var failure = queryParsingFailure(responseText, command);
  // The editor changed while the query ran: a position in the old text would mark the wrong place of the new one
  if (failure == null || (editor != null && origin.generation !== editor.changeGeneration())) {
    globalNotifyError(responseText);
    return;
  }

  var title = "Syntax error at line " + (failure.line + origin.line + 1) + ", column " + (failure.ch + (failure.line === 0 ? origin.ch : 0) + 1);
  var message = failure.message != null ? failure.message : "The server does not give the details of the error in production mode.";

  $("#queryErrorTitle").text(title);
  $("#queryErrorMessage").text(message);
  $("#queryError").show();
  queryErrorMarkEditor(failure, origin, command);
}

// ===== Named query tabs =====
//
// Each tab is an independent investigation: its own draft (a CodeMirror document, so its undo history too), language,
// limit and profiling choice, and its own result with the view it was left on (table search, order and page, chart
// choices, graph canvas with its pins, selection, pan and zoom, graph search). Switching back restores all of it from
// memory without running anything. Results live in memory for the current login and database only: a login, a logout
// or another database starts again from a blank "Query 1".
//
// A response belongs to the tab that asked for it. Every run is stamped { session, tabId, runId } when it is
// dispatched, and the stamp is checked when the response arrives: a closed tab, a newer run of the same tab or a
// session that has ended since all mean "ignore". A response for a tab that is not showing is stored in that tab and
// rendered when it is activated; it never paints into the tab that is.
//
// The rules above are plain functions over a state object (studio/test/query-tabs.test.js); the DOM functions below
// them only move the shared editor, result views and canvas between that state and the page.

var QUERY_TAB_NAME_MAX = 60;

/** The tabs of one session: in strip order, by id, and which one is showing. */
function queryTabsCreateState() {
  return { session: 0, nextId: 1, order: [], byId: {}, activeId: null, database: null, restoring: false };
}

/** A blank tab. The canvas, table and chart parts are filled in as the tab is used. */
function queryTabNew(id, doc) {
  return {
    id: id,
    name: "Query " + id,
    doc: doc,
    cleanGeneration: doc.changeGeneration(true),
    language: "sql",
    limit: "20",
    profile: false,
    historyIndex: -1,
    historyBuffer: "",
    runId: 0,
    running: false,
    progressTimer: null,
    progress: null,
    pending: [],
    result: null,
    explainPlan: null,
    profileData: null,
    countHtml: "",
    elapsed: "",
    json: "",
    explainText: "",
    chart: { spec: null, signature: "", type: "line" },
    table: { search: "", order: [], page: 0 },
    graph: { cy: null, el: null, ridMap: {}, totalEdges: 0, search: "", layout: null, statusHtml: "" },
    view: "tab-table-sel",
  };
}

/** Adds a tab at the end of the strip. `makeDoc()` supplies its document. Ids only grow within a session. */
function queryTabsAdd(state, makeDoc) {
  const tab = queryTabNew(state.nextId++, makeDoc());
  state.order.push(tab.id);
  state.byId[tab.id] = tab;
  return tab;
}

/** What the user typed as a name: trimmed and cut to the length the strip can show; a blank keeps the current name. */
function queryTabName(text, current) {
  const name = text == null ? "" : String(text).trim();
  return name === "" ? current : name.substring(0, QUERY_TAB_NAME_MAX);
}

/** An edit since the text was last run, saved or loaded from the history or the saved queries. */
function queryTabIsDirty(tab) {
  return !tab.doc.isClean(tab.cleanGeneration);
}

/** Takes a tab out of the strip. Returns { removed, successor } (the right neighbour, else the left, else null), or null. */
function queryTabsRemove(state, id) {
  const index = state.order.indexOf(id);
  if (index < 0) return null;

  const removed = state.byId[id];
  state.order.splice(index, 1);
  delete state.byId[id];
  const successor = state.order.length === 0 ? null : index < state.order.length ? state.order[index] : state.order[index - 1];
  return { removed: removed, successor: successor };
}

/**
 * Ends the session: every tab is handed back (so its canvas, timers and results can be released) and the next tab is
 * Query 1 again. Every run of the old session stops owning anything, whatever ids the next session hands out.
 */
function queryTabsReset(state, database) {
  const dropped = state.order.map(function (id) {
    return state.byId[id];
  });
  state.session++;
  state.nextId = 1;
  state.order = [];
  state.byId = {};
  state.activeId = null;
  state.database = database;
  return dropped;
}

/** Stamps a run of a tab: { session, tabId, runId }, or null when there is no such tab. A newer run supersedes older ones. */
function queryRunBegin(state, tabId) {
  const tab = state.byId[tabId];
  if (tab == null) return null;
  tab.runId++;
  tab.running = true;
  return { session: state.session, tabId: tabId, runId: tab.runId };
}

/** The tab a response belongs to, or null when it must be ignored (session ended, tab closed, run superseded). */
function queryRunOwner(state, run) {
  if (run == null || run.session !== state.session) return null;
  const tab = state.byId[run.tabId];
  return tab != null && tab.runId === run.runId ? tab : null;
}

/** A run is over (answered or failed): marks its tab idle, unless the run no longer owns it. Returns the tab or null. */
function queryRunEnd(state, run) {
  const tab = queryRunOwner(state, run);
  if (tab != null) tab.running = false;
  return tab;
}

/**
 * Closes a tab, asking first when it holds a draft that was neither run nor saved. Answering no changes nothing. The
 * hooks do what the page does: confirmDiscard(tab, proceed), dispose(tab), activate(id) and createBlank().
 */
function queryTabsClose(state, id, hooks) {
  const tab = state.byId[id];
  if (tab == null) return;

  const close = function () {
    const result = queryTabsRemove(state, id);
    if (result == null) return;
    hooks.dispose(result.removed);
    if (state.activeId !== id) return;
    state.activeId = null;
    if (result.successor != null) hooks.activate(result.successor);
    else hooks.createBlank();
  };

  if (queryTabIsDirty(tab)) hooks.confirmDiscard(tab, close);
  else close();
}

/**
 * Another database was picked: the tabs and results belong to the old one, so they go. When a tab holds a draft that
 * was neither run nor saved the user is asked first, with the tabs named; answering no puts the old database back and
 * leaves everything as it was. Picking the database that is already open does nothing. The hooks do what the page
 * does: confirmDiscard(names, proceed, cancel), reset() and revert(previousDatabase).
 */
function queryTabsSwitchDatabase(state, database, hooks) {
  if (!database || database === state.database) return;
  // The tabs were opened before any database was picked: nothing ran, so the first pick is theirs, not a switch
  if (state.database == null) {
    state.database = database;
    return;
  }

  const drafts = [];
  for (let i = 0; i < state.order.length; i++) {
    const tab = state.byId[state.order[i]];
    if (queryTabIsDirty(tab)) drafts.push(tab.name);
  }
  if (drafts.length === 0) {
    hooks.reset();
    return;
  }

  const previous = state.database;
  hooks.confirmDiscard(drafts, hooks.reset, function () {
    hooks.revert(previous);
  });
}

// ----- The page side -----

var queryTabs = queryTabsCreateState();

function queryActiveTab() {
  return queryTabs.byId[queryTabs.activeId] || null;
}

function queryTabsRestoring() {
  return queryTabs.restoring;
}

/** The shared view a tab is showing: the id of the result view (Table, Graph, Chart, Json, Explain). */
function queryCurrentView() {
  return $("#tabs-command .active").attr("id");
}

function queryNewDoc() {
  return new CodeMirror.Doc("", getEditorMode());
}

// ----- Strip -----

function queryTabsRenderStrip() {
  const $list = $("#queryTabList").empty();
  for (let i = 0; i < queryTabs.order.length; i++) {
    const tab = queryTabs.byId[queryTabs.order[i]];
    const active = tab.id === queryTabs.activeId;
    const $chip = $("<div>", { class: "query-tab" + (active ? " active" : ""), "data-tab-id": tab.id });

    const $name = $("<button>", {
      type: "button",
      role: "tab",
      class: "query-tab-name",
      "aria-selected": active ? "true" : "false",
      tabindex: active ? "0" : "-1",
      title: tab.name,
    });
    $name.attr("data-on-click", "activateQueryTab").attr("data-args", JSON.stringify([tab.id]));
    $name.append($("<span>", { class: "query-tab-label" }).text(tab.name));
    $name.append($("<i>", { class: "fa fa-spinner fa-spin query-tab-running", "aria-hidden": "true", title: "Running" }).prop("hidden", !tab.running));
    $name.append($("<span>", { class: "query-tab-dirty", title: "Not run or saved", "aria-label": "has changes that were not run or saved" }).text("\u25CF").prop("hidden", !queryTabIsDirty(tab)));
    $chip.append($name);

    const $rename = $("<button>", { type: "button", class: "query-tab-action", title: "Rename", "aria-label": "Rename " + tab.name });
    $rename.attr("data-on-click", "renameQueryTab").attr("data-args", JSON.stringify([tab.id])).append($("<i>", { class: "fa fa-pen", "aria-hidden": "true" }));
    $chip.append($rename);

    const $close = $("<button>", { type: "button", class: "query-tab-action", title: "Close", "aria-label": "Close " + tab.name });
    $close.attr("data-on-click", "closeQueryTab").attr("data-args", JSON.stringify([tab.id])).append($("<i>", { class: "fa fa-times", "aria-hidden": "true" }));
    $chip.append($close);

    $list.append($chip);
    // With more tabs than the strip is wide, the one showing must not sit out of sight
    if (active) $chip[0].scrollIntoView({ block: "nearest", inline: "nearest" });
  }
}

/** The dirty dot and the running spinner of one tab, without rebuilding the strip (this runs on every keystroke). */
function queryTabsRefreshBadges(tab) {
  const $chip = $("#queryTabList .query-tab[data-tab-id='" + tab.id + "']");
  $chip.find(".query-tab-dirty").prop("hidden", !queryTabIsDirty(tab));
  $chip.find(".query-tab-running").prop("hidden", !tab.running);
}

// ----- Moving the shared page between tabs -----

/** Where the table was left: the search text, the order and the page. */
function queryTableCapture() {
  if (!$.fn.dataTable.isDataTable("#result")) return { search: "", order: [], page: 0 };
  const dt = $("#result").DataTable();
  return { search: dt.search(), order: dt.order(), page: dt.page() };
}

/** Puts the table back where the active tab left it; run after the table was rebuilt from the tab's result. */
function queryTableApply(state) {
  if (!$.fn.dataTable.isDataTable("#result")) return;
  const dt = $("#result").DataTable();
  if (state.search) dt.search(state.search);
  if (state.order && state.order.length > 0) dt.order(state.order);
  dt.draw(false);
  if (state.page > 0) dt.page(state.page).draw("page");
}

/** Rebuilds the Table view from the active tab's result, then restores its search, order and page. */
function queryRenderTable() {
  // A tab with no result must not show the rows of the tab before it
  if (globalResultset == null && $.fn.dataTable.isDataTable("#result")) {
    $("#result").DataTable().destroy();
    $("#result").empty();
  }
  renderTable();
  const tab = queryActiveTab();
  if (tab != null && globalResultset != null && globalResultset.records.length > 0) queryTableApply(tab.table);
}

/** The Graph view was shown: build the canvas for the result, or wake the one this tab kept. */
function queryShowGraph() {
  if (globalCy == null) {
    renderGraph();
    return;
  }
  if (queryTabs.graphResume) {
    queryTabs.graphResume = false;
    globalCy.resize();
    physicsSync();
  }
}

/** Renders the view that is showing, from the active tab's state. */
function queryViewRender(view) {
  if (view == "tab-table-sel") queryRenderTable();
  else if (view == "tab-graph-sel") queryShowGraph();
  else if (view == "tab-chart-sel") renderQueryChart();
}

/** Gives the active tab the canvas element renderGraph() will draw into, releasing the one it had. */
function queryGraphContainer() {
  const tab = queryActiveTab();
  if (tab == null) return $("#graph");
  queryGraphRelease(tab);
  const el = document.createElement("div");
  el.className = "query-graph-canvas";
  document.getElementById("graph").appendChild(el);
  tab.graph.el = el;
  return $(el);
}

/** renderGraph() built a canvas: it belongs to the active tab, which now keeps it. */
function queryGraphRegister(cy) {
  const tab = queryActiveTab();
  if (tab != null) tab.graph.cy = cy;
}

/** Destroys a tab's canvas (a new result replaced it, or the tab closed) and forgets what went with it. */
function queryGraphRelease(tab) {
  if (tab.graph.cy != null) {
    if (globalCy === tab.graph.cy) {
      physicsStop();
      globalCy = null;
    }
    try {
      tab.graph.cy.destroy();
    } catch (e) {
      // already gone
    }
  }
  if (tab.graph.el != null && tab.graph.el.parentNode != null) tab.graph.el.parentNode.removeChild(tab.graph.el);
  tab.graph = { cy: null, el: null, ridMap: {}, totalEdges: 0, search: "", layout: null, statusHtml: "" };
}

/** Leaves the active tab: everything the shared page holds for it goes into the tab. */
function queryTabCapture(tab) {
  tab.language = $("#inputLanguage").val();
  tab.limit = $("#inputLimit").val();
  tab.profile = $("#profileCommand").prop("checked");
  tab.historyIndex = historyNavIndex;
  tab.historyBuffer = historyNavBuffer;
  tab.result = globalResultset;
  tab.explainPlan = globalExplainPlan;
  tab.countHtml = $("#result-num").html();
  tab.elapsed = $("#result-elapsed").html();
  tab.json = $("#resultJson").val();
  tab.explainText = $("#resultExplain").val();
  tab.chart = { spec: chartSpec, signature: chartSignature, type: chartType };
  tab.table = queryTableCapture();
  tab.view = queryCurrentView() || "tab-table-sel";
  tab.graph.search = $("#inputGraphSearch").val();

  // The canvas stays where it is, hidden: its selection, pan, zoom and pins are the canvas's own state
  physicsStop();
  if (typeof cancelRecordEditor === "function") cancelRecordEditor();
  if (globalCy != null && globalCy === tab.graph.cy) {
    tab.graph.ridMap = globalRenderedVerticesRID;
    tab.graph.totalEdges = globalTotalEdges;
    tab.graph.layout = globalLayout;
    tab.graph.statusHtml = $("#graphStatus").html();
  } else if (globalCy == null && tab.graph.cy != null) {
    queryGraphRelease(tab);
  }
  if (tab.graph.el != null) tab.graph.el.hidden = true;
}

/** Shows a tab: its document, controls, result, chart choices, canvas and view are put on the shared page. */
function queryTabRestore(tab) {
  queryTabs.restoring = true;
  try {
    // A syntax error under the editor and its mark belong to the text of the tab that was left
    queryErrorClear();
    editor.swapDoc(tab.doc);
    // The language change must not mistake a switch between two tabs for the user changing the editor's purpose
    vecWasSearching = vecModeForLanguage(tab.language) != null;
    setEditorLanguage(tab.language);
    $("#inputLimit").val(tab.limit);
    $("#profileCommand").prop("checked", tab.profile);
    historyNavIndex = tab.historyIndex;
    historyNavBuffer = tab.historyBuffer;

    globalResultset = tab.result;
    globalExplainPlan = tab.explainPlan;
    $("#result-num").html(tab.countHtml);
    $("#result-elapsed").html(tab.elapsed);
    $("#resultJson").val(tab.json);
    $("#resultExplain").val(tab.explainText);
    renderFlameGraph(tab.explainPlan, tab.profileData);

    chartSpec = tab.chart.spec;
    chartSignature = tab.chart.signature;
    chartType = tab.chart.type;
    $("#chartTypeBtns button").removeClass("active");
    $("#chartTypeBtns button[data-chart-type='" + chartType + "']").addClass("active");

    // The canvas of this tab, and no other, is the one showing
    queryTabs.order.forEach(function (id) {
      const other = queryTabs.byId[id];
      if (other.graph.el != null) other.graph.el.hidden = other !== tab;
    });
    globalCy = tab.graph.cy;
    globalRenderedVerticesRID = tab.graph.cy != null ? tab.graph.ridMap : {};
    globalTotalEdges = tab.graph.cy != null ? tab.graph.totalEdges : 0;
    if (tab.graph.cy != null) {
      globalLayout = tab.graph.layout;
      $("#graphStatus").html(tab.graph.statusHtml);
      queryTabs.graphResume = true;
    } else {
      // No canvas yet: the status of another tab's graph must not stay under this one
      $("#graphStatus").html("<span>&nbsp;</span>");
    }
    $("#inputGraphSearch").val(tab.graph.search);

    queryRunPaint(tab);

    const current = queryCurrentView();
    if (current === tab.view) queryViewRender(tab.view);
    else $("#" + tab.view).tab("show");
    // The split view is one mode of the page, not of a tab: a tab with no result to split leaves it
    splitViewResultChanged();
  } finally {
    queryTabs.restoring = false;
  }

  queryTabsFlushPending(tab);
}

/** What happened to a tab while it was not showing (a failed run, a warning) is told when it is. */
function queryTabsFlushPending(tab) {
  const pending = tab.pending;
  tab.pending = [];
  for (let i = 0; i < pending.length; i++) {
    if (pending[i].type === "notify") globalNotify.apply(null, pending[i].args);
    else if (pending[i].type === "vecError") vecShowError(pending[i].message);
  }
}

/** A message for a tab: shown now when it is the one showing, otherwise kept for when it is. */
function queryTabNotify(tab, title, message, type) {
  if (tab.id === queryTabs.activeId) globalNotify(title, message, type);
  else tab.pending.push({ type: "notify", args: [title, message, type] });
}

/** The same for a failed command, from the response text the server sent. */
function queryTabNotifyError(tab, responseText) {
  const notification = globalErrorNotification(responseText);
  queryTabNotify(tab, notification[0], notification[1], "danger");
}

function queryTabVecError(tab, message) {
  if (tab.id === queryTabs.activeId) vecShowError(message);
  else tab.pending.push({ type: "vecError", message: message });
}

// ----- Runs -----

/** The spinner and the progress bar follow the tab that is showing. */
function queryRunPaint(tab) {
  $("#executeSpinner").toggle(tab.running);
  if (tab.progress != null) {
    $("#commandProgressLabel").html(tab.progress.label);
    $("#commandProgressBar").css("width", tab.progress.width);
    $("#commandProgress").show();
  } else {
    $("#commandProgress").hide();
    $("#commandProgressLabel").html("");
    $("#commandProgressBar").css("width", "0%");
  }
}

/** Dispatches a run for the tab that is showing: its stamp is how the response finds its way back. */
function queryRunStart() {
  const tab = queryActiveTab();
  if (tab == null) return null;
  stopCommandProgressMonitor(tab);
  const run = queryRunBegin(queryTabs, tab.id);
  queryTabsRefreshBadges(tab);
  queryRunPaint(tab);
  return run;
}

/** The run is over: its tab stops spinning and stops polling, unless a newer run of that tab took over. */
function queryRunFinish(run) {
  const tab = queryRunEnd(queryTabs, run);
  if (tab == null) return;
  stopCommandProgressMonitor(tab);
  queryTabsRefreshBadges(tab);
  if (tab.id === queryTabs.activeId) queryRunPaint(tab);
}

/** Marks the text of the active tab as run, saved or loaded, so closing the tab does not ask about it. */
function queryTabMarkClean() {
  const tab = queryActiveTab();
  if (tab == null) return;
  tab.cleanGeneration = tab.doc.changeGeneration(true);
  queryTabsRefreshBadges(tab);
}

/**
 * Stores a result in its tab. When the tab is showing, the page shows it; otherwise it waits in the tab. Either way
 * the tab's old canvas, table position and search are gone: they belonged to the old result.
 */
function queryResultStore(tab, parts) {
  queryGraphRelease(tab);
  tab.result = parts.result;
  tab.explainPlan = parts.explainPlan;
  tab.profileData = parts.profileData;
  tab.countHtml = parts.countHtml;
  tab.elapsed = parts.elapsed;
  tab.json = parts.json;
  tab.explainText = parts.explainText;
  tab.table = { search: "", order: [], page: 0 };
  tab.graph.search = "";

  if (tab.id !== queryTabs.activeId) return;
  globalResultset = tab.result;
  globalExplainPlan = tab.explainPlan;
  globalCy = null;
  $("#result-num").html(tab.countHtml);
  $("#result-elapsed").html(tab.elapsed);
  $("#resultJson").val(tab.json);
  $("#resultExplain").val(tab.explainText);
  renderFlameGraph(tab.explainPlan, tab.profileData);
}

// ----- Tab commands -----

function queryTabsLeaveActive() {
  const tab = queryActiveTab();
  if (tab != null) queryTabCapture(tab);
}

function queryTabsActivate(tab) {
  queryTabs.activeId = tab.id;
  queryTabRestore(tab);
  queryTabsRenderStrip();
}

function newQueryTab() {
  queryTabsLeaveActive();
  const tab = queryTabsAdd(queryTabs, queryNewDoc);
  queryTabsActivate(tab);
  editor.focus();
}

function activateQueryTab(id) {
  if (id === queryTabs.activeId || queryTabs.byId[id] == null) return;
  queryTabsLeaveActive();
  queryTabsActivate(queryTabs.byId[id]);
}

/** Releases what a tab holds that does not free itself: its canvas, its progress timer, its run. */
function queryTabDispose(tab) {
  tab.runId++;
  tab.running = false;
  stopCommandProgressMonitor(tab);
  queryGraphRelease(tab);
}

function closeQueryTab(id) {
  const tab = queryTabs.byId[id];
  if (tab == null) return;
  if (id === queryTabs.activeId) queryTabsLeaveActive();

  queryTabsClose(queryTabs, id, {
    confirmDiscard: function (dirty, proceed) {
      globalConfirm(
        "Close query tab",
        "<b>" + escapeHtml(dirty.name) + "</b> has changes that were not run or saved. Close it and discard them?",
        "warning",
        proceed
      );
    },
    dispose: queryTabDispose,
    activate: function (nextId) {
      queryTabsActivate(queryTabs.byId[nextId]);
    },
    createBlank: function () {
      queryTabsActivate(queryTabsAdd(queryTabs, queryNewDoc));
    },
  });
  queryTabsRenderStrip();
}

// A middle click on a tab closes it, as it does in a browser (a tab with changes still asks first)
if (typeof document !== "undefined")
  $(document).on("auxclick", ".query-tab-name", function (event) {
    if (event.button !== 1) return;
    event.preventDefault();
    // the id as the tab's own Close button carries it: a number, which closeQueryTab compares strictly
    closeQueryTab(JSON.parse($(this).closest(".query-tab").find("[data-on-click=closeQueryTab]").attr("data-args"))[0]);
  });

/** Turns the tab's name into a field: Enter or leaving it keeps the typed name (a blank keeps the old one), Escape cancels. */
function renameQueryTab(id) {
  const tab = queryTabs.byId[id];
  if (tab == null) return;
  const $label = $("#queryTabList .query-tab[data-tab-id='" + id + "'] .query-tab-label");
  if ($label.length === 0 || $label.find("input").length > 0) return;

  const $input = $("<input>", { type: "text", class: "query-tab-rename-input", maxlength: QUERY_TAB_NAME_MAX, "aria-label": "Tab name" }).val(tab.name);
  let done = false;
  const finish = function (keep) {
    if (done) return;
    done = true;
    if (keep) tab.name = queryTabName($input.val(), tab.name);
    queryTabsRenderStrip();
    $("#queryTabList .query-tab[data-tab-id='" + id + "'] .query-tab-name").trigger("focus");
  };
  $input.on("keydown", function (e) {
    e.stopPropagation();
    if (e.key === "Enter") finish(true);
    else if (e.key === "Escape") finish(false);
  });
  $input.on("blur", function () {
    finish(true);
  });
  $input.on("click", function (e) {
    e.stopPropagation();
  });
  $label.empty().append($input);
  $input.trigger("focus").trigger("select");
}

/** Arrow keys, Home and End move between tabs, F2 renames: the tab strip is one tab stop, as a tablist is. */
$(document).on("keydown", "#queryTabList .query-tab-name", function (e) {
  const ids = queryTabs.order;
  const at = ids.indexOf(Number($(this).closest(".query-tab").attr("data-tab-id")));
  let next = null;
  if (e.key === "ArrowRight") next = ids[(at + 1) % ids.length];
  else if (e.key === "ArrowLeft") next = ids[(at - 1 + ids.length) % ids.length];
  else if (e.key === "Home") next = ids[0];
  else if (e.key === "End") next = ids[ids.length - 1];
  else if (e.key === "F2") {
    e.preventDefault();
    renameQueryTab(ids[at]);
    return;
  }
  if (next == null) return;
  e.preventDefault();
  activateQueryTab(next);
  $("#queryTabList .query-tab[data-tab-id='" + next + "'] .query-tab-name").trigger("focus");
});

/**
 * Starts the session over: every tab and result of the old one is released and a blank Query 1 is showing. A login, a
 * logout and a change of database all end the session, so no result is ever shown to another user or database.
 */
function resetQueryTabs() {
  const dropped = queryTabsReset(queryTabs, typeof getCurrentDatabase === "function" ? getCurrentDatabase() : null);
  dropped.forEach(queryTabDispose);
  if (editor == null) return;

  // Nothing of the old session stays on the shared page
  globalResultset = null;
  globalExplainPlan = null;
  globalCy = null;
  globalRenderedVerticesRID = {};
  globalTotalEdges = 0;
  $("#graph").empty();
  resetHistoryNavigation();
  const tab = queryTabsAdd(queryTabs, queryNewDoc);
  tab.profileData = null;
  queryTabs.activeId = tab.id;
  queryTabs.restoring = true;
  try {
    editor.swapDoc(tab.doc);
    vecWasSearching = false;
    setEditorLanguage("sql");
    $("#result-num").html("");
    $("#result-elapsed").html("");
    $("#resultJson").val("");
    $("#resultExplain").val("");
    $("#inputGraphSearch").val("");
    renderFlameGraph(null, null);
    chartSpec = null;
    chartSignature = "";
    queryRunPaint(tab);
    if ($.fn.dataTable.isDataTable("#result")) {
      $("#result").DataTable().destroy();
      $("#result").empty();
    }
  } finally {
    queryTabs.restoring = false;
  }
  queryTabsRenderStrip();
}

// A database that is not the one the tabs were opened for ends the session, after asking when a draft would be lost;
// picking the same one again does not
$(document).on("databaseChanged", function (e, dbName) {
  if (editor == null) return;
  queryTabsSwitchDatabase(queryTabs, dbName, {
    confirmDiscard: function (names, proceed, cancel) {
      globalConfirm(
        "Switch database",
        "Switching to <b>" + escapeHtml(dbName) + "</b> closes every query tab and result of <b>" + escapeHtml(queryTabs.database) +
          "</b>. These tabs have changes that were not run or saved: <b>" + names.map(escapeHtml).join("</b>, <b>") + "</b>. Switch anyway?",
        "warning",
        proceed,
        cancel
      );
    },
    reset: resetQueryTabs,
    revert: function (previous) {
      setCurrentDatabase(previous);
      $(document).trigger("databaseChanged", [previous]);
    },
  });
});
