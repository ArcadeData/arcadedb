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

// Two more places that spliced a free-form database or type name into a selector (issue #15141, which names the second as
// "not covered"): the group database filter of the Security page (`option[value="NAME"]`, thrown when the groups were
// loaded while a database named `a"b` exists, so the whole Groups tab stayed empty) and "Select all <type>" of the graph
// view (a Cytoscape `[type = 'NAME']` selector, thrown for a type named `it's`).
//
// Run with:
//
//     node --test studio/test/name-in-selector-more.test.js
//
// @author Luca Garulli (l.garulli@arcadedata.com)

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const JS_DIR = path.join(__dirname, "..", "src", "main", "resources", "static", "js");
const utilsSrc = fs.readFileSync(path.join(JS_DIR, "studio-utils.js"), "utf8");
const graphFunctionsSrc = fs.readFileSync(path.join(JS_DIR, "studio-graph-functions.js"), "utf8");
const securitySrc = fs.readFileSync(path.join(JS_DIR, "studio-security.js"), "utf8");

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

// Throws like Sizzle / Cytoscape for `[attr="value"]` / `[attr = 'value']` whose value is not one well-formed quoted token.
function parseAttributeSelector(selector) {
  const m = /\[\s*([a-z-]+)\s*=\s*(["'])(.*)\]$/.exec(selector);
  if (m == null) return null;
  const value = m[3];
  if (!value.endsWith(m[2]) || value.slice(0, -1).includes(m[2])) throw new Error("Syntax error, unrecognized expression: " + selector);
  return { attribute: m[1], value: value.slice(0, -1) };
}

test("the group database filter keeps the database that was selected, whatever its name holds", () => {
  const names = ['a"b', "it's", "plain", "*"];
  const options = names.map((n) => ({ attrs: { value: n } }));
  const collection = (elements) => ({
    length: elements.length,
    filter: (fn) => collection(elements.filter((e) => fn.call(e))),
  });
  const sandbox = {
    $: (el) => ({ attr: (name) => el.attrs[name] }),
  };
  const code = extractFn(utilsSrc, "filterByAttribute") + "\n" + extractFn(utilsSrc, "hasOptionWithValue");
  const hasOptionWithValue = vm.runInNewContext("(function () {" + code + "; return hasOptionWithValue; })()", sandbox);
  const select = {
    find(selector) {
      // the old code asked for `option[value="NAME"]`, which throws for a name with a quote: only the plain tag may be asked
      assert.equal(selector, "option");
      return collection(options);
    },
  };

  for (const name of names) assert.equal(hasOptionWithValue(select, name), true, "the option " + JSON.stringify(name) + " is found");
  assert.equal(hasOptionWithValue(select, "missing"), false);
  assert.equal(hasOptionWithValue(select, null), false);
});

test("the groups tab no longer builds an option selector out of a database name", () => {
  // the call site: the previous value of the filter is looked up with the helper, not with a selector made of it
  assert.doesNotMatch(securitySrc, /option\[value="' *\+/, "an option selector must not be made of a database name");
  assert.match(securitySrc, /hasOptionWithValue\(filterSelect, currentVal\)/);
});

test("Select all <type> selects the vertices and edges of a type whose name holds a quote", () => {
  const elements = ["T'4", 'a"b', "plain", "T'4"].map((type, i) => ({ id: i, type, selected: false }));
  const wrap = (el) => ({ data: (name) => el[name], select: () => (el.selected = true) });
  const collection = (items) => ({
    filter: (fn) => collection(items.filter((e) => fn(wrap(e)))),
    select: () => items.forEach((e) => (e.selected = true)),
    unselect() {},
  });
  const globalCy = {
    nodes: () => collection([]),
    // the strict stand-in: a selector with a malformed quoted value throws, as Cytoscape does
    elements(selector) {
      if (selector === undefined) return collection(elements);
      const attr = parseAttributeSelector(selector);
      return collection(elements.filter((e) => e[attr.attribute] === attr.value));
    },
  };
  const sandbox = { globalCy, globalGraphSettings: { cumulativeSelection: true }, graphOperationInBatch: (fn) => fn() };
  vm.runInNewContext(extractFn(graphFunctionsSrc, "selectGraphElementByType") + "\nselectGraphElementByType(\"T'4\");", sandbox);

  assert.deepEqual(
    elements.map((e) => e.selected),
    [true, false, false, true],
  );
});
