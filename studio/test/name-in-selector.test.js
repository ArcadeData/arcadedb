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

// A database or type name is free-form. Studio used to splice it into a jQuery attribute selector
// (`li[data-db="NAME"]`, `tr[data-type='NAME']`): a quote in the name ends the value early and jQuery throws a syntax
// error. For the database selector that is fatal, the exception is thrown while the login completes, so a server with
// one database named `a"b` showed a blank Studio to every user; for the user, token and group permission tables it
// stopped a database or type with a `'` in its name from being added.
//
// The stand-in for jQuery below is strict in the way Sizzle is: a selector whose attribute value is not one quoted token
// throws "Syntax error, unrecognized expression", the message the browser reports for these names. Run with:
//
//     node --test studio/test/name-in-selector.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const JS_DIR = path.join(__dirname, "..", "src", "main", "resources", "static", "js");
const utilsSrc = fs.readFileSync(path.join(JS_DIR, "studio-utils.js"), "utf8");
const databaseSrc = fs.readFileSync(path.join(JS_DIR, "studio-database.js"), "utf8");
const securitySrc = fs.readFileSync(path.join(JS_DIR, "studio-security.js"), "utf8");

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

// ---------------------------------------------------------------------------------------------------------------------
// A stand-in for the part of jQuery the three call sites use. An element is { attrs, classes }.
// ---------------------------------------------------------------------------------------------------------------------

// Throws like Sizzle for `[attr="value"]` / `[attr='value']` whose value is not a single well-formed quoted token.
function parseAttributeSelector(selector) {
  const m = /\[([a-z-]+)=(["'])(.*)\]$/.exec(selector);
  if (m == null) return null;
  const quote = m[2];
  const value = m[3];
  if (!value.endsWith(quote) || value.slice(0, -1).includes(quote)) throw new Error("Syntax error, unrecognized expression: " + selector);
  return { attribute: m[1], value: value.slice(0, -1) };
}

class Collection {
  constructor(elements) {
    this.elements = elements;
  }

  get length() {
    return this.elements.length;
  }

  find(selector) {
    const attr = parseAttributeSelector(selector);
    if (attr == null) return new Collection(this.elements);
    return new Collection(this.elements.filter((e) => e.attrs[attr.attribute] === attr.value));
  }

  filter(fn) {
    return new Collection(this.elements.filter((e) => fn.call(e)));
  }

  removeClass(name) {
    this.elements.forEach((e) => e.classes.delete(name));
    return this;
  }

  addClass(name) {
    this.elements.forEach((e) => e.classes.add(name));
    return this;
  }

  attr(name) {
    return this.elements.length > 0 ? this.elements[0].attrs[name] : undefined;
  }
}

function load(...fns) {
  const names = fns.map(([src, name]) => extractFn(src, name));
  return names.join("\n");
}

test("selecting a database whose name has a double quote marks that entry and does not throw", () => {
  const rows = [{ "data-db": 'a"b' }, { "data-db": "plain" }, { "data-db": "it's" }].map((attrs) => ({ attrs, classes: new Set() }));
  // the one widget selectDbInWidget walks: .find() answers like jQuery would, strictly
  const widget = {
    find(selector) {
      if (selector === ".db-name") return { text() {} };
      return new Collection(rows).find(selector);
    },
    attr() {},
  };
  const sandbox = {
    $: function (arg) {
      if (arg === ".searchable-db-select") return { each: (fn) => fn.call(widget) };
      if (arg === widget) return widget;
      return new Collection([arg]);
    },
  };
  const code = load([utilsSrc, "filterByAttribute"], [databaseSrc, "selectDbInWidget"]);
  vm.runInNewContext(code + "\nselectDbInWidget('a\"b');", sandbox);
  assert.deepEqual(
    rows.map((r) => [r.attrs["data-db"], r.classes.has("active")]),
    [['a"b', true], ["plain", false], ["it's", false]],
  );
});

test("filterByAttribute matches the attribute value exactly, whatever characters the name holds", () => {
  const names = ['a"b', "it's", "a]b", 'x"] , [y="', "plain", "Plain", ""];
  const rows = names.map((n) => ({ attrs: { "data-db": n }, classes: new Set() }));
  const sandbox = { $: (el) => new Collection([el]) };
  const code = load([utilsSrc, "filterByAttribute"]);
  const filterByAttribute = vm.runInNewContext("(" + code + ")", sandbox);
  for (const name of names) {
    const found = filterByAttribute(new Collection(rows), "data-db", name);
    assert.equal(found.length, 1, "exactly one row for " + JSON.stringify(name));
    assert.equal(found.attr("data-db"), name);
  }
  assert.equal(filterByAttribute(new Collection(rows), "data-db", "missing").length, 0);
});

test("the permission tables recognise a row for a name with a quote instead of throwing", () => {
  const rows = [{ attrs: { "data-db": "it's", "data-type": "T'4" }, classes: new Set() }];
  let appended = 0;
  const sandbox = {
    $: function (arg) {
      if (typeof arg === "string") {
        if (arg === "#userNewDatabase") return { val: () => "it's", };
        if (arg === "#tokenNewType") return { val: () => "T'4" };
        if (arg === "#groupNewType") return { val: () => "T'4" };
        parseAttributeSelector(arg);
        return new Collection(rows);
      }
      return new Collection([arg]);
    },
    appendDatabaseRow: () => appended++,
    appendGroupTypeRow: () => appended++,
  };
  const code = load([utilsSrc, "filterByAttribute"], [securitySrc, "addUserDatabaseRow"], [securitySrc, "addGroupTypeRow"]);
  // a row for the name is already there: both functions must return without adding another
  vm.runInNewContext(code + "\naddUserDatabaseRow(); addGroupTypeRow();", sandbox);
  assert.equal(appended, 0);
});
