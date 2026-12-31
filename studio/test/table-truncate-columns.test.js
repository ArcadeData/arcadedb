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

// "Truncate columns" used to rewrite every string longer than 30 characters to its first 30 plus "..." in the data of the
// table itself (issue #15695), so a column dragged wider could not show more of the value and the CSV, Excel and copy
// exports got the cut text. The cell is now cut by its width (CSS), and the table holds the whole value.
//
// What a browser lays out is checked by e2e-studio/tests/table-truncate-columns.spec.ts; this test pins what the data of
// the table is, and that the cut is asked of the stylesheet. Run with:
//
//     node --test studio/test/table-truncate-columns.test.js
//
// @author Luca Garulli (l.garulli@arcadedata.com)

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const JS_DIR = path.join(__dirname, "..", "src", "main", "resources", "static", "js");
const CSS = fs.readFileSync(path.join(__dirname, "..", "src", "main", "resources", "static", "css", "studio.css"), "utf8");
const tableSrc = fs.readFileSync(path.join(JS_DIR, "studio-table.js"), "utf8");
const utilsSrc = fs.readFileSync(path.join(JS_DIR, "studio-utils.js"), "utf8");

function extractFn(src, name) {
  const start = src.indexOf("function " + name + "(");
  if (start < 0) throw new Error("function not found: " + name);
  let i = src.indexOf("{", start) + 1;
  let depth = 1;
  while (i < src.length && depth > 0) {
    const c = src[i++];
    if (c === "{") depth++;
    else if (c === "}") depth--;
  }
  return src.substring(start, i);
}

const LONG = "Axiom Bank, National Association of Georgia";

// Runs renderTable() against a stand-in for the part of jQuery and DataTables it uses, and answers what it asked of them.
function render(truncate, records) {
  const calls = { toggleClass: [], removeClass: [], dataTable: null };
  const chain = new Proxy(function () {}, {
    get(target, prop) {
      if (prop === "prop") return () => truncate;
      if (prop === "toggleClass") return (name, on) => (calls.toggleClass.push([name, on]), chain);
      if (prop === "removeClass") return (name) => (calls.removeClass.push(name), chain);
      if (prop === "DataTable")
        return (config) => {
          calls.dataTable = config;
          return chain;
        };
      if (prop === "length") return 0;
      return chain;
    },
    apply: () => chain,
  });
  const $ = (arg) => {
    if (arg === "<div/>") {
      // the entity decoding html().text() performs on the escaped values
      let html = "";
      return {
        html(value) {
          html = value;
          return this;
        },
        text: () => html.replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&quot;/g, '"').replace(/&#039;/g, "'").replace(/&amp;/g, "&"),
      };
    }
    return chain;
  };
  $.fn = { dataTable: { isDataTable: () => false } };

  const sandbox = {
    $,
    globalResultset: { records, vertices: [], edges: [] },
    globalStorageLoad: () => null,
    studioAction: () => "",
    STUDIO_ARG_THIS: "this",
    splitViewTableRendered() {},
  };
  // renderTable() with the functions it calls (issue #15936), and the column list they read, as the sources write them
  const metadataColumns = /^var TABLE_METADATA_COLUMNS = .*;$/m.exec(tableSrc);
  assert.ok(metadataColumns, "studio-table.js defines TABLE_METADATA_COLUMNS");
  const code = [
    extractFn(utilsSrc, "escapeHtml"),
    metadataColumns[0],
    extractFn(tableSrc, "tableColumnNames"),
    extractFn(tableSrc, "tableCellValue"),
    extractFn(tableSrc, "renderTable"),
    "renderTable();",
  ].join("\n");
  vm.runInNewContext(code, sandbox);
  return calls;
}

test("the data of the table holds the whole value, so a wider column and the exports show all of it", () => {
  const calls = render(true, [{ name: LONG, short: "abc" }]);

  const row = calls.dataTable.data[0];
  assert.deepEqual(Array.from(row), [LONG, "abc"]);
  assert.ok(!row.some((v) => v.endsWith("...")), "no value is cut to 30 characters and an ellipsis");
});

test("with truncation on the cell is marked for the stylesheet to cut by its width, and carries the whole value as its tooltip", () => {
  const calls = render(true, [{ name: LONG, short: "abc", quoted: "it's <b>" + "x".repeat(40) }]);

  assert.deepEqual(calls.toggleClass.find((c) => c[0] === "truncate-cells"), ["truncate-cells", true]);
  assert.ok(calls.removeClass.includes("col-resized"), "a new render rebuilds the header, so the dragged widths are gone");

  const [name, short, quoted] = calls.dataTable.columns;
  const cell = () => ({ title: "" });
  let td = cell();
  name.createdCell(td, LONG);
  assert.equal(td.title, LONG);
  td = cell();
  short.createdCell(td, "abc");
  assert.equal(td.title, "abc");
  // the data holds the escaped value: the tooltip is its text, not its markup
  td = cell();
  const escaped = calls.dataTable.data[0][2];
  quoted.createdCell(td, escaped);
  assert.equal(td.title, "it's <b>" + "x".repeat(40));
});

test("every string cell has its value as tooltip: the cut is by width, so a short value of wide glyphs is cut too", () => {
  // "W" is wider than the "0" that 30ch is measured in: 25 of them can be cut though they are fewer than 30 characters
  const wide = "W".repeat(25);
  // 12 characters of "<&>" escape to 4 + 5 + 4 = 13 each: the tooltip is the text, not the markup
  const markup = "<&>".repeat(4);
  const calls = render(true, [{ wide, markup, count: 5 }]);
  const [wideColumn, markupColumn, countColumn] = calls.dataTable.columns;
  const row = calls.dataTable.data[0];

  let td = { title: "" };
  wideColumn.createdCell(td, row[0]);
  assert.equal(td.title, wide);
  td = { title: "" };
  markupColumn.createdCell(td, row[1]);
  assert.equal(td.title, markup);
  td = { title: "" };
  countColumn.createdCell(td, 5);
  assert.equal(td.title, "", "what is not a string is not cut by the stylesheet");
});

test("with truncation off nothing is cut and no cell is marked", () => {
  const calls = render(false, [{ name: LONG }]);

  assert.deepEqual(calls.toggleClass.find((c) => c[0] === "truncate-cells"), ["truncate-cells", false]);
  const td = { title: "" };
  calls.dataTable.columns[0].createdCell(td, LONG);
  assert.equal(td.title, "");
  assert.deepEqual(Array.from(calls.dataTable.data[0]), [LONG]);
});

test("the stylesheet cuts a truncated cell by its width until the user resizes a column", () => {
  const cut = /#tab-table \.table\.truncate-cells tbody td \{([^}]*)\}/.exec(CSS);
  assert.ok(cut, "the rule that cuts a cell");
  assert.match(cut[1], /overflow:\s*hidden/);
  assert.match(cut[1], /text-overflow:\s*ellipsis/);
  assert.match(cut[1], /white-space:\s*nowrap/);
  assert.match(cut[1], /max-width:\s*30ch/);

  // a resized table is governed by the width of the column alone, or dragging could not show more
  const resized = /#tab-table \.table\.truncate-cells\.col-resized tbody td \{([^}]*)\}/.exec(CSS);
  assert.ok(resized, "the rule that lifts the cap once a column was dragged");
  assert.match(resized[1], /max-width:\s*none/);
});
