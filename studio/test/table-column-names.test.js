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

// The result table collected its columns in a plain object (`columns[name] = true`, then `!columns[name]` to test for a
// column already seen). A property name is free-form, and the names of Object.prototype's members (`constructor`, `toString`,
// `valueOf`, `hasOwnProperty`, `__proto__`) already answer truthy on an empty object, so a column with one of those names was
// never created: `select 1 as constructor, 2 as b` showed only b. A row that lacked such a column answered the function it
// inherits from Object instead of a missing value.
//
// These tests run the real renderTable() against a stand-in for jQuery/DataTables that records the table definition it is
// given: the column titles and the cell texts. Run with:
//
//     node --test studio/test/table-column-names.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const JS_DIR = path.join(__dirname, "..", "src", "main", "resources", "static", "js");
const tableSrc = fs.readFileSync(path.join(JS_DIR, "studio-table.js"), "utf8");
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
  if (depth !== 0) throw new Error("unbalanced braces while extracting " + name);
  return src.substring(start, i);
}

// A jQuery whose every call answers itself, except the few the table reads, and whose DataTable() keeps its definition.
function renderedTable(records) {
  let definition = null;
  const chain = new Proxy(function () {}, {
    get(target, key) {
      if (key === "prop") return () => true;
      if (key === "DataTable") return (config) => {
        definition = config;
        return chain;
      };
      return chain;
    },
    apply() {
      return chain;
    },
  });
  const $ = function () {
    return chain;
  };
  $.fn = { dataTable: { isDataTable: () => false } };

  const sandbox = { $: $, globalResultset: { records: records }, globalStorageLoad: (key, fallback) => fallback, studioAction: () => "", splitViewTableRendered() {} };
  // everything renderTable() calls that is defined in the table and utility sources, taken as they are
  const code = [
    utilsSrc.includes("function escapeHtml(") ? extractFn(utilsSrc, "escapeHtml") : "",
    // the declaration as the source writes it, so the test cannot drift from the list the table uses
    (tableSrc.match(/^var TABLE_METADATA_COLUMNS = .*;$/m) || [""])[0],
    tableSrc.includes("function tableColumnNames(") ? extractFn(tableSrc, "tableColumnNames") : "",
    tableSrc.includes("function tableCellValue(") ? extractFn(tableSrc, "tableCellValue") : "",
    extractFn(tableSrc, "renderTable"),
    "renderTable();",
  ].join("\n");
  vm.runInNewContext(code, sandbox);
  assert.ok(definition, "renderTable did not create a DataTable");
  // across the context boundary: plain copies, so the comparisons below see arrays of this realm
  return JSON.parse(JSON.stringify({ titles: definition.columns.map((c) => c.title), rows: definition.data }));
}

test("a column named like a member of Object.prototype is a column of the table", () => {
  const table = renderedTable([JSON.parse('{"constructor":1,"toString":2,"b":3,"__proto__":4,"hasOwnProperty":5,"valueOf":6}')]);
  assert.deepEqual(table.titles, ["constructor", "toString", "b", "__proto__", "hasOwnProperty", "valueOf"]);
  assert.deepEqual(table.rows, [["1", "2", "3", "4", "5", "6"]]);
});

test("a row without the column shows a null, not what Object provides under that name", () => {
  const table = renderedTable([{ constructor: "Ferrari", name: "a" }, { name: "b" }]);
  assert.deepEqual(table.titles, ["constructor", "name"]);
  assert.deepEqual(table.rows, [["Ferrari", "a"], ["&lt;null&gt;", "b"]]);
});

test("@rid and @type lead, @in and @out close, the rest keeps its order", () => {
  const table = renderedTable([{ z: 1, "@out": "#1:1", "@cat": "e", "@type": "T", "@rid": "#7:0", a: 2, "@in": "#1:0" }]);
  assert.deepEqual(table.titles, ["@rid", "@type", "z", "a", "@in", "@out"]);
});
