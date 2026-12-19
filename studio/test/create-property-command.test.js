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

// The "Add Property" dialog built its CREATE PROPERTY statement inline. The Regexp field went into the statement as
// REGEXP '<text with every quote doubled>', but a backslash is the escape character of a SQL string literal and a doubled
// quote is not an escaped quote to this parser, so a regular expression such as \d+ (or \. or \w) made the statement a
// syntax error ("token recognition error at: ''\d'") and a quote in it split the literal in two. "Of Type" went in unquoted,
// so a type name with a space (offered by the dialog's own list) was a syntax error too, and both fields were read even when
// the property type the user ended on has no such field.
//
// The assembly is now the pure buildCreatePropertyCommand(). The tests read the literal back the way the SQL parser does
// (backslash escapes the next character) and compare it with what the user typed. Run with:
//
//     node --test studio/test/create-property-command.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const JS_DIR = path.join(__dirname, "..", "src", "main", "resources", "static", "js");
const dbSrc = fs.readFileSync(path.join(JS_DIR, "studio-database.js"), "utf8");
const utilsSrc = fs.readFileSync(path.join(JS_DIR, "studio-utils.js"), "utf8");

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
  if (depth !== 0) throw new Error("unbalanced braces while extracting " + name + ": reached end of file");
  return src.substring(start, i);
}

eval(extractFn(utilsSrc, "quoteSqlName"));
eval(extractFn(utilsSrc, "quoteSqlString"));
eval(extractFn(dbSrc, "buildCreatePropertyCommand"));

// The value of the first single-quoted SQL literal after `keyword` in `sql`: a backslash escapes the next character.
function literalAfter(sql, keyword) {
  const start = sql.indexOf(keyword + " '");
  assert.notEqual(start, -1, "no " + keyword + " literal in: " + sql);
  let i = start + keyword.length + 2;
  let value = "";
  while (i < sql.length) {
    const c = sql[i];
    if (c === "\\") {
      value += sql[i + 1];
      i += 2;
    } else if (c === "'") {
      return { value: value, rest: sql.substring(i + 1) };
    } else {
      value += c;
      i++;
    }
  }
  assert.fail("unterminated literal in: " + sql);
}

function opts(overrides) {
  return Object.assign(
    {
      typeName: "Doc",
      name: "p",
      type: "STRING",
      ofType: "",
      defaultVal: "",
      regexp: "",
      min: "",
      max: "",
      mandatory: false,
      notNull: false,
      hidden: false,
      readOnly: false,
      external: false,
      compression: "none",
      ifNotExists: false,
    },
    overrides,
  );
}

test("a regular expression with a backslash or a quote reads back as typed", () => {
  for (const regexp of ["\\d+", "^[A-Z]\\.[a-z]+$", "\\w+@\\w+", "it's", "a\\'b", "trailing\\", "'", "\\\\"]) {
    const sql = buildCreatePropertyCommand(opts({ regexp: regexp }));
    const literal = literalAfter(sql, "REGEXP");
    assert.equal(literal.value, regexp, "regexp " + JSON.stringify(regexp) + " in: " + sql);
    assert.equal(literal.rest, ")", "nothing but the closing parenthesis may follow the literal: " + sql);
  }
});

test("a plain regular expression and the other constraints are emitted unchanged", () => {
  assert.equal(
    buildCreatePropertyCommand(opts({ regexp: "[A-Za-z0-9]+", mandatory: true, notNull: true, min: "2", max: "9", defaultVal: "'x'" })),
    "CREATE PROPERTY `Doc`.`p` STRING (MANDATORY true, NOTNULL true, DEFAULT 'x', MIN 2, MAX 9, REGEXP '[A-Za-z0-9]+')",
  );
  assert.equal(buildCreatePropertyCommand(opts({ ifNotExists: true, type: "INTEGER" })), "CREATE PROPERTY `Doc`.`p` IF NOT EXISTS INTEGER");
});

test("a type name in Of Type is quoted, a built-in one too", () => {
  assert.equal(buildCreatePropertyCommand(opts({ type: "LIST", ofType: "My Type" })), "CREATE PROPERTY `Doc`.`p` LIST OF `My Type`");
  assert.equal(buildCreatePropertyCommand(opts({ type: "LINK", ofType: "a.b" })), "CREATE PROPERTY `Doc`.`p` LINK OF `a.b`");
  assert.equal(buildCreatePropertyCommand(opts({ type: "EMBEDDED", ofType: "STRING" })), "CREATE PROPERTY `Doc`.`p` EMBEDDED OF `STRING`");
});

test("Of Type and Regexp typed before the property type was switched are not part of the declaration", () => {
  assert.equal(buildCreatePropertyCommand(opts({ type: "INTEGER", ofType: "STRING", regexp: "\\d+" })), "CREATE PROPERTY `Doc`.`p` INTEGER");
  assert.equal(buildCreatePropertyCommand(opts({ type: "LIST", ofType: "STRING", regexp: "\\d+" })), "CREATE PROPERTY `Doc`.`p` LIST OF `STRING`");
});

test("the external compression policy is a literal", () => {
  assert.equal(
    buildCreatePropertyCommand(opts({ external: true, compression: "fast" })),
    "CREATE PROPERTY `Doc`.`p` STRING (EXTERNAL true, COMPRESSION 'fast')",
  );
  assert.equal(buildCreatePropertyCommand(opts({ external: true, compression: "none" })), "CREATE PROPERTY `Doc`.`p` STRING (EXTERNAL true)");
});
