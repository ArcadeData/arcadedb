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
    if (activeTab == "tab-table-sel") {
      if (!keepTable) renderTable();
    } else if (activeTab == "tab-graph-sel" && globalCy == null) renderGraph();
    else if (activeTab == "tab-chart-sel") renderQueryChart();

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
