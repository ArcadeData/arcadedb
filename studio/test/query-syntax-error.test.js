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

// A query the server cannot parse is shown under the editor with the failing token marked, not only in a toast whose
// text ("Error on execution of the command") says nothing when the server runs in production mode. queryParsingFailure()
// reads the position and message out of the error body; the bodies below are what the server answers.
//
// Run with:
//
//     node --test studio/test/query-syntax-error.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const src = fs.readFileSync(path.join(__dirname, "..", "src", "main", "resources", "static", "js", "studio-query.js"), "utf8");

function extractFn(name) {
  const start = src.indexOf("function " + name + "(");
  if (start < 0) throw new Error("function not found in studio-query.js: " + name);
  let i = src.indexOf("{", start) + 1;
  let depth = 1;
  while (i < src.length && depth > 0) {
    const c = src[i++];
    if (c === "{") depth++;
    else if (c === "}") depth--;
  }
  return src.substring(start, i);
}

// The functions under test share a constant and call each other, so they are loaded together in one sandbox. `editor` and `$`
// are the two globals of the page they reach: the tests give them the part of CodeMirror and jQuery that is used.
function load(globals) {
  const code = [
    'var QUERY_ERROR_AT = /line (\\d+)(?::|,\\s*column\\s*)(\\d+)/i;',
    ...["queryErrorMessage", "queryParsingFailure", "queryErrorUnits", "queryErrorMarkEditor", "queryErrorShow", "queryErrorClearMarks", "queryErrorClear", "queryErrorOrigin"].map(extractFn),
  ].join("\n");
  const sandbox = { queryErrorMark: null, queryErrorLine: null, ...globals };
  vm.runInNewContext(code, sandbox);
  return sandbox;
}

// What the sandbox builds has the prototypes of its own realm, which deepEqual refuses: compare plain copies
const plain = (value) => (value == null ? value : JSON.parse(JSON.stringify(value)));
const parsingFailure = load({}).queryParsingFailure;
const queryParsingFailure = (...args) => plain(parsingFailure(...args));

const body = (exception, detail) => JSON.stringify({ error: "Cannot execute command", exception, ...(detail === undefined ? {} : { detail }) });

test("an OpenCypher syntax error gives the line, column, token and message", () => {
  const command = "MATCH (e:Entity {name: 'Kissimmee'}\nreturn e";
  const failure = queryParsingFailure(
    body("com.arcadedb.exception.CommandParsingException", "Syntax error at line 2:0 - mismatched input 'return' expecting {')', WHERE} -> InputMismatchException"),
    command,
  );

  assert.deepEqual(failure, { message: "mismatched input 'return' expecting {')', WHERE}", line: 1, ch: 0, length: 6 });
});

test("an SQL syntax error loses the statement and caret the server echoes after the message", () => {
  const command = "select from Entity wher x";
  const failure = queryParsingFailure(
    body(
      "com.arcadedb.exception.CommandSQLParsingException",
      "SQL syntax error at line 1, column 24: extraneous input 'x' expecting {<EOF>, ';'} select from Entity wher x                         ^",
    ),
    command,
  );

  assert.deepEqual(failure, { message: "extraneous input 'x' expecting {<EOF>, ';'}", line: 0, ch: 24, length: 1 });
});

test("a body with the class but neither a position nor a message is not taken for a syntax error", () => {
  // a command the parser accepted and the engine refused is a CommandParsingException too: its toast stays
  assert.equal(queryParsingFailure(body("com.arcadedb.exception.CommandSQLParsingException"), "selec from Entity"), null);
  assert.equal(queryParsingFailure(body("com.arcadedb.exception.CommandParsingException", "Unknown function 'foo'"), "RETURN foo()"), null);
});

test("a failure that is not a parsing failure is left to the toast", () => {
  assert.equal(queryParsingFailure(body("com.arcadedb.exception.SchemaException", "Type with name 'x' was not found"), "select from x"), null);
  assert.equal(queryParsingFailure("not json", "select from x"), null);
});

// ---------------------------------------------------------------------------------------------------------------------
// The position the server sends (issue #15691), in every mode: it is what a production-mode server still says.
// ---------------------------------------------------------------------------------------------------------------------

const withPosition = (position, detail) => JSON.stringify({ error: "Cannot execute command", exception: "com.arcadedb.exception.CommandParsingException", position, ...(detail === undefined ? {} : { detail }) });

test("a production-mode body has the position and no message: the place is marked, the panel says why there is no text", () => {
  const failure = queryParsingFailure(withPosition({ line: 2, column: 4, length: 6 }), "MATCH (e\nreturn e");

  assert.deepEqual(failure, { message: null, line: 1, ch: 4, length: 6 });
});

test("the position wins over the message, and the message is still cleaned of what the panel shows", () => {
  const command = "select from Entity wher x";
  const failure = queryParsingFailure(
    withPosition(
      { line: 1, column: 24, length: 1 },
      "SQL syntax error at line 1, column 24: extraneous input 'x' expecting {<EOF>, ';'}\nselect from Entity wher x\n                        ^ -> CommandSQLParsingException",
    ),
    command,
  );

  assert.deepEqual(failure, { message: "extraneous input 'x' expecting {<EOF>, ';'}", line: 0, ch: 24, length: 1 });
});

test("the end of the input has a token length of 0: one character is marked", () => {
  assert.equal(queryParsingFailure(withPosition({ line: 1, column: 19, length: 0 }), "MATCH (n) RETURN n.").length, 1);
});

// A server that predates "position" sends nothing and the message is all there is. One that has dropped the position on purpose
// (the failure is in a statement a procedure runs from a string) sends null: the line and column of its message are places in
// that string, and marking them in the editor would mark an unrelated token.
test("a position the server dropped on purpose is not read from the message instead", () => {
  const detail = "Syntax error at line 1:9 - mismatched input 'RETURN' expecting {')', WHERE} -> InputMismatchException";
  const command = "CALL apoc.cypher.run('MATCH (n RETURN n', {}) YIELD value RETURN value";

  assert.equal(queryParsingFailure(withPosition(null, detail), command), null);
  // the same body from a server that does not send the member at all is a legacy one: its message is read
  const legacy = queryParsingFailure(body("com.arcadedb.exception.CommandParsingException", detail), command);
  assert.equal(legacy.line, 0);
  assert.equal(legacy.ch, 9);
});

test("a position that is not a position is not trusted", () => {
  for (const position of [{ line: 0, column: 0 }, { line: 1, column: -1 }, { line: "1", column: 0 }, { line: 1 }, null, 5]) {
    assert.equal(queryParsingFailure(withPosition(position), "x"), null, JSON.stringify(position));
  }
});

// ---------------------------------------------------------------------------------------------------------------------
// Marking the editor
// ---------------------------------------------------------------------------------------------------------------------

function fakeEditor(lines, generation = 1) {
  const marks = [];
  const lineClasses = [];
  return {
    marks,
    lineClasses,
    lineCount: () => lines.length,
    getLine: (n) => lines[n],
    getValue: () => lines.join("\n"),
    changeGeneration: () => generation,
    markText: (from, to, options) => {
      const mark = { from, to, options, cleared: false, clear() { this.cleared = true; } };
      marks.push(mark);
      return mark;
    },
    addLineClass: (line, where, name) => {
      lineClasses.push({ line, where, name });
      return { line };
    },
    removeLineClass: () => {},
  };
}

const marksOf = (editor) => plain(editor.marks.map((m) => [m.from, m.to]));

function fakeJQuery(shown) {
  return (selector) => ({
    text: (t) => (shown[selector] = t),
    show: () => (shown[selector + ":visible"] = true),
    hide: () => (shown[selector + ":visible"] = false),
  });
}

test("the failing token is marked at the editor position, counted in UTF-16 units though the server counts code points", () => {
  const editor = fakeEditor(["RETURN '😀😀' + ) AS v"]);
  const { queryErrorMarkEditor } = load({ editor });

  // the server says column 14: two supplementary characters take 4 UTF-16 units but 2 columns, so the ')' is at 16
  queryErrorMarkEditor({ line: 0, ch: 14, length: 1 }, { line: 0, ch: 0 }, "RETURN '😀😀' + ) AS v");

  assert.deepEqual(marksOf(editor), [[{ line: 0, ch: 16 }, { line: 0, ch: 17 }]]);
  assert.deepEqual(plain(editor.lineClasses), [{ line: 0, where: "background", name: "query-error-line" }]);
});

test("a selection that is run on its own is offset back to its place in the editor", () => {
  const editor = fakeEditor(["RETURN 1;", "MATCH (n RETURN n"]);
  const { queryErrorMarkEditor } = load({ editor });

  // "MATCH (n RETURN n" is selected from column 0 of line 2 and fails at its column 9; "RETURN 2" selected at column 8 of line 1 fails at 3
  queryErrorMarkEditor({ line: 0, ch: 9, length: 6 }, { line: 1, ch: 0 }, "MATCH (n RETURN n");
  assert.deepEqual(marksOf(editor), [[{ line: 1, ch: 9 }, { line: 1, ch: 15 }]]);

  const shifted = fakeEditor(["RETURN 1; MATCH (n RETURN n"]);
  load({ editor: shifted }).queryErrorMarkEditor({ line: 0, ch: 9, length: 6 }, { line: 0, ch: 10 }, "MATCH (n RETURN n");
  assert.deepEqual(marksOf(shifted), [[{ line: 0, ch: 19 }, { line: 0, ch: 25 }]]);
});

test("the end of the line is marked on its last character, and a line the editor no longer has is not marked", () => {
  const editor = fakeEditor(["MATCH (n) RETURN n."]);
  const { queryErrorMarkEditor } = load({ editor });

  queryErrorMarkEditor({ line: 0, ch: 19, length: 1 }, { line: 0, ch: 0 }, "MATCH (n) RETURN n.");
  assert.deepEqual(marksOf(editor), [[{ line: 0, ch: 18 }, { line: 0, ch: 19 }]]);

  queryErrorMarkEditor({ line: 5, ch: 0, length: 1 }, { line: 0, ch: 0 }, "x");
  assert.equal(editor.marks.length, 1);
});

test("the end of the input of a selection is marked inside the selection, not on the text after it", () => {
  // "MATCH (n) RETURN n." is selected and run; the editor's line goes on with "RETURN 2". The input ends at column 19.
  const editor = fakeEditor(["MATCH (n) RETURN n.RETURN 2"]);
  const { queryErrorMarkEditor } = load({ editor });

  queryErrorMarkEditor({ line: 0, ch: 19, length: 1 }, { line: 0, ch: 0 }, "MATCH (n) RETURN n.");

  assert.deepEqual(marksOf(editor), [[{ line: 0, ch: 18 }, { line: 0, ch: 19 }]]);
});

test("the end of the input after a supplementary character marks the whole character, not its second half", () => {
  // the SQL line comment runs to the end of the input: "SELECT FROM -- 😀" has 16 code points and the failure is at its end
  const line = "SELECT FROM -- 😀";
  const editor = fakeEditor([line]);
  const { queryErrorMarkEditor } = load({ editor });

  queryErrorMarkEditor({ line: 0, ch: 16, length: 1 }, { line: 0, ch: 0 }, line);

  assert.equal(line.length, 17);
  assert.deepEqual(marksOf(editor), [[{ line: 0, ch: 15 }, { line: 0, ch: 17 }]]);
});

test("a second failure with no edit in between replaces the marks of the first one", () => {
  const editor = fakeEditor(["MATCH (e"]);
  const { queryErrorMarkEditor } = load({ editor });

  queryErrorMarkEditor({ line: 0, ch: 6, length: 1 }, { line: 0, ch: 0 }, "MATCH (e");
  queryErrorMarkEditor({ line: 0, ch: 6, length: 1 }, { line: 0, ch: 0 }, "MATCH (e");

  assert.equal(editor.marks.length, 2);
  assert.equal(editor.marks[0].cleared, true, "the mark of the first failure is gone, or the next edit leaves it on the page");
  assert.equal(editor.marks[1].cleared, false);
});

test("the panel says where, with the message, or that the server does not give it", () => {
  const shown = {};
  const editor = fakeEditor(["MATCH (e"]);
  const context = load({ editor, $: fakeJQuery(shown), globalNotifyError: () => assert.fail("a syntax error is not a toast") });

  context.queryErrorShow(withPosition({ line: 1, column: 8, length: 1 }, "Syntax error at line 1:8 - mismatched input"), "MATCH (e", { line: 0, ch: 0, generation: 1 });
  assert.equal(shown["#queryErrorTitle"], "Syntax error at line 1, column 9");
  assert.equal(shown["#queryErrorMessage"], "mismatched input");
  assert.equal(shown["#queryError:visible"], true);

  context.queryErrorShow(withPosition({ line: 1, column: 8, length: 1 }), "MATCH (e", { line: 0, ch: 0, generation: 1 });
  assert.match(shown["#queryErrorMessage"], /does not give the details/);
});

test("an error that is not a syntax error, or that lands after the text was edited, is a toast", () => {
  const toasts = [];
  const shown = {};
  const editor = fakeEditor(["MATCH (e"], 2);
  const context = load({ editor, $: fakeJQuery(shown), globalNotifyError: (t) => toasts.push(t) });

  context.queryErrorShow(body("com.arcadedb.exception.SchemaException", "Type with name 'x' was not found"), "select from x", { line: 0, ch: 0, generation: 2 });
  // generation 1 was run, the editor is at 2: the position would mark the wrong place of the new text
  context.queryErrorShow(withPosition({ line: 1, column: 8, length: 1 }, "mismatched input"), "MATCH (e", { line: 0, ch: 0, generation: 1 });

  assert.equal(toasts.length, 2);
  assert.equal(shown["#queryError:visible"], undefined);
  assert.equal(editor.marks.length, 0);
});
