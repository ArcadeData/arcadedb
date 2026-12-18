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

// Studio parsed every server answer with JSON.parse, which reads a number as a double: a LONG above 2^53 or a DECIMAL with
// more than 15 significant digits that the server sent exactly was shown rounded (id 9007199254740993 as 9007199254740992,
// Long.MIN_VALUE as -9223372036854776000), in the table, the Json tab and the record editor. studioParseJson() keeps such a
// number as an exact number (prints as the server's text, counts as its approximation in arithmetic and in the charts). Run with:
//
//     node --test studio/test/lossless-json-numbers.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const JS_DIR = path.join(__dirname, "..", "src", "main", "resources", "static", "js");
const read = (f) => fs.readFileSync(path.join(JS_DIR, f), "utf8");
const utilsSrc = read("studio-utils.js");
const chartSrc = read("studio-chart.js");
const editorSrc = read("studio-record-editor.js");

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
  if (depth !== 0) throw new Error("unbalanced braces while extracting " + name);
  return src.substring(start, i);
}

const ctx = vm.createContext({ JSON: JSON, Number: Number, isFinite: isFinite, parseInt: parseInt, String: String });
const code = [
  "studioExactNumber", "studioIsExactNumber", "studioNumberForm", "studioParseJson", "escapeHtml", "quoteSqlName",
].map((n) => extractFn(utilsSrc, n)).concat(["chartIsExactNumber", "chartToMillis", "chartCellKind"].map((n) => extractFn(chartSrc, n)))
  .concat(["recordEditorDisplayValue", "recordEditorSqlValue", "buildRecordEditorUpdate"].map((n) => extractFn(editorSrc, n))).join("\n");
vm.runInContext("var CHART_MIN_EPOCH_MS = 0, CHART_MAX_EPOCH_MS = 4e12, CHART_ISO_DATE = /^\\d{4}-/;\n" + code, ctx);
const run = (expr) => vm.runInContext(expr, ctx);

const BODY = '{"id":9007199254740993,"d":12345678901234567890.123456789,"l":-9223372036854775808,"f":0.1,"g":1.0,"h":0.30000000000000004,"s":12345,"big":1e300,"list":[18014398509481985]}';

// Exact digits need what studioParseJson needs of the runtime: the source text of a number in a JSON.parse reviver and
// JSON.rawJSON. The Node the Maven build pins (studio/pom.xml, v20) has neither, so the checks that read digits beyond 2^53
// run where the runtime has them, and the fallback below runs everywhere.
const EXACT = (() => {
  let source = false;
  JSON.parse("1", (key, value, context) => {
    source = context != null && context.source === "1";
    return value;
  });
  return source && typeof JSON.rawJSON === "function";
})();
const NEEDS_EXACT = EXACT ? false : "this runtime has no JSON.parse source text / JSON.rawJSON";

test("a long beyond 2^53 and a high-precision decimal keep the digits the server sent", { skip: NEEDS_EXACT }, () => {
  ctx.body = BODY;
  assert.equal(run("String(studioParseJson(body).id)"), "9007199254740993");
  assert.equal(run("String(studioParseJson(body).d)"), "12345678901234567890.123456789");
  assert.equal(run("String(studioParseJson(body).l)"), "-9223372036854775808");
  assert.equal(run("String(studioParseJson(body).list[0])"), "18014398509481985");
  // what the table shows (escapeHtml of the cell) and what the Json tab shows (JSON.stringify of the data)
  assert.equal(run("escapeHtml(studioParseJson(body).id)"), "9007199254740993");
  assert.equal(run("JSON.stringify(studioParseJson(body).l)"), "-9223372036854775808");
  assert.equal(run("JSON.stringify(studioParseJson(body).d)"), "12345678901234567890.123456789");
});

test("every number a double holds exactly stays a plain number", () => {
  ctx.body = BODY;
  for (const key of ["f", "g", "h", "s", "big"]) assert.equal(run("typeof studioParseJson(body)." + key), "number", key);
  assert.equal(run("studioParseJson(body).h"), 0.30000000000000004);
  assert.equal(run("studioParseJson('[1, 2.5, \"1234567890123456789012\"]')[2]"), "1234567890123456789012");
});

test("an exact number still counts as a number for the charts and arithmetic", { skip: NEEDS_EXACT }, () => {
  ctx.body = BODY;
  assert.equal(run("chartCellKind(studioParseJson(body).id)"), "number");
  assert.equal(run("Number(studioParseJson(body).id)"), 9007199254740992);
});

test("an exact number that is an epoch in milliseconds is still a time for the charts", () => {
  assert.equal(run("chartCellKind(studioExactNumber('1710000000000.123456'))"), "time");
  assert.equal(run("chartToMillis(studioExactNumber('1710000000000.123456'))"), 1710000000000.1235);
  assert.equal(run("chartCellKind(studioExactNumber('12345678901234567890.123456789'))"), "number");
});

// A property of a record is plain JSON, so one named studioExactNumber (or any other name) must stay what it is.
test("a record that has a property called studioExactNumber is not taken for an exact number", () => {
  ctx.body = '{"studioExactNumber":true,"amount":42}';
  assert.equal(run("studioIsExactNumber(studioParseJson(body))"), false);
  assert.equal(run("chartIsExactNumber(studioParseJson(body))"), false);
  assert.equal(run("escapeHtml(studioParseJson(body))"), "{&quot;studioExactNumber&quot;:true,&quot;amount&quot;:42}");
  assert.equal(run("studioIsExactNumber(studioExactNumber('9007199254740993'))"), true);
  assert.equal(run("chartIsExactNumber(studioExactNumber('9007199254740993'))"), true);
});

// A browser with the source text of a number but no JSON.rawJSON could only print the digits back as a string, which the
// record editor would write as text: it parses as before.
test("without JSON.rawJSON every number stays a plain number", () => {
  const limited = vm.createContext({ JSON: { parse: JSON.parse, stringify: JSON.stringify }, Number, isFinite, parseInt, String });
  vm.runInContext(["studioExactNumber", "studioNumberForm", "studioParseJson"].map((n) => extractFn(utilsSrc, n)).join("\n"), limited);
  limited.body = BODY;
  assert.equal(vm.runInContext("typeof studioParseJson(body).id", limited), "number");
  assert.equal(vm.runInContext("studioParseJson(body).id", limited), 9007199254740992);
});

test("a record with such a number saved without a change writes nothing", () => {
  ctx.body = BODY;
  run("var original = studioParseJson(JSON.stringify(studioParseJson(body))); var current = studioParseJson(body);");
  assert.equal(run("buildRecordEditorUpdate('#1:0', original, current)"), null);
});
