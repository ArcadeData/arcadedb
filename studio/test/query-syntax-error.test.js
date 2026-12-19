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

const queryParsingFailure = new Function(extractFn("queryParsingFailure") + "; return queryParsingFailure;")();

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

test("a production-mode body has the class but no detail: no message and no position", () => {
  const failure = queryParsingFailure(body("com.arcadedb.exception.CommandSQLParsingException"), "selec from Entity");

  assert.deepEqual(failure, { message: null, line: -1, ch: -1, length: 1 });
});

test("a failure that is not a parsing failure is left to the toast", () => {
  assert.equal(queryParsingFailure(body("com.arcadedb.exception.SchemaException", "Type with name 'x' was not found"), "select from x"), null);
  assert.equal(queryParsingFailure("not json", "select from x"), null);
});
