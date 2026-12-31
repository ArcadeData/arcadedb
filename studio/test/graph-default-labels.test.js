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

// A graph used to show anonymous circles until each type was told which property to label with. Now a vertex is
// labelled with the first of its name, title or label properties that holds text ("automatic"), and the choices are:
//  - the default setting, automatic unless someone chose otherwise. A stored "" is what every earlier Studio wrote the
//    first time any graph setting was saved, because "" was the only default: it means automatic, so a returning user
//    gets labels too. "(none)" is its own value, "@none", and stays blank;
//  - a type's own choice, which wins; an old stored "" there was a deliberate "(none)";
//  - edges: the automatic default labels vertices only.
//
// Run with:
//
//     node --test studio/test/graph-default-labels.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const SRC = fs.readFileSync(path.join(__dirname, "..", "src", "main", "resources", "static", "js", "studio-graph-widget.js"), "utf8");

function extractFn(name) {
  const start = SRC.indexOf("function " + name + "(");
  if (start < 0) throw new Error("function not found: " + name);
  let i = SRC.indexOf("{", start);
  let depth = 1;
  i++;
  while (i < SRC.length && depth > 0) {
    const c = SRC[i];
    if (c === "{") depth++;
    else if (c === "}") depth--;
    i++;
  }
  return SRC.substring(start, i);
}

for (const name of ["GRAPH_LABEL_AUTO", "GRAPH_LABEL_NONE", "GRAPH_LABEL_AUTO_PROPERTIES"]) {
  const m = new RegExp("^var " + name + " = .*;$", "m").exec(SRC);
  if (!m) throw new Error("constant not found: " + name);
  eval(m[0]);
}

function ownProperty(object, key) {
  return Object.prototype.hasOwnProperty.call(object, key) ? object[key] : undefined;
}

var globalGraphSettings = { types: {}, maxLabelLength: 45, defaultLabel: "@auto" };
var globalStorageSave = () => {};
for (const name of [
  "getOrCreateStyleTypeAttrib",
  "saveGraphTypeStyles",
  "graphDefaultLabelSetting",
  "graphLabelSetting",
  "graphLabelProperty",
  "resolveLabel",
  "resolveFullLabel",
])
  eval(extractFn(name));

function reset(defaultLabel) {
  globalGraphSettings = { types: {}, maxLabelLength: 45, defaultLabel: defaultLabel };
}

/** A type the way createVertex()/createEdge() register it before asking for its label. */
function typeOf(name, element, labelText) {
  globalGraphSettings.types[name] = { element: element };
  if (labelText !== undefined) globalGraphSettings.types[name].labelText = labelText;
}

// ----- the default setting -----

test("the default is automatic, and so is a missing or stored-empty value", () => {
  assert.equal(graphDefaultLabelSetting(undefined), "@auto");
  assert.equal(graphDefaultLabelSetting(null), "@auto");
  assert.equal(graphDefaultLabelSetting(""), "@auto", "what earlier Studios stored without anyone choosing it");
  assert.equal(graphDefaultLabelSetting("@none"), "@none");
  assert.equal(graphDefaultLabelSetting("name"), "name");
  assert.equal(graphDefaultLabelSetting("@type"), "@type");
});

test("automatic labels a vertex with its name, else its title, else its label", () => {
  reset("@auto");
  typeOf("Entity", "v");

  assert.equal(resolveLabel("Entity", { name: "Kissimmee", title: "t" }), "Kissimmee");
  assert.equal(resolveLabel("Entity", { title: "Florida atlas", label: "l" }), "Florida atlas");
  assert.equal(resolveLabel("Entity", { label: "L" }), "L");
  assert.equal(resolveFullLabel("Entity", { name: "Kissimmee" }), "Kissimmee");
});

test("automatic skips an empty or non-text value and falls through to the next property", () => {
  reset("@auto");
  typeOf("Entity", "v");

  assert.equal(resolveLabel("Entity", { name: "", title: "Orlando" }), "Orlando");
  assert.equal(resolveLabel("Entity", { name: 42, title: "Orlando" }), "Orlando", "a number is not a name");
  assert.equal(resolveLabel("Entity", { name: null, title: null }), "");
  assert.equal(resolveLabel("Entity", { kind: "city" }), "", "no such property: no label, not a guess");
  assert.equal(resolveLabel("Entity", {}), "");
});

test("a stored empty default still gives labels; an explicit none stays blank", () => {
  reset("");
  typeOf("Entity", "v");
  assert.equal(resolveLabel("Entity", { name: "Kissimmee" }), "Kissimmee");

  reset("@none");
  typeOf("Entity", "v");
  assert.equal(resolveLabel("Entity", { name: "Kissimmee" }), "");
});

test("the other defaults keep their meaning", () => {
  reset("name");
  typeOf("Entity", "v");
  assert.equal(resolveLabel("Entity", { name: "Kissimmee", title: "t" }), "Kissimmee");
  assert.equal(resolveLabel("Entity", { title: "t" }), "", "a chosen property is not replaced by another");

  reset("@type");
  typeOf("Entity", "v");
  assert.equal(resolveLabel("Entity", { name: "Kissimmee" }), "Entity");
});

// ----- a type's own choice -----

test("a type's own choice wins over the default, whatever the default is", () => {
  reset("@auto");
  typeOf("Entity", "v", "kind");
  typeOf("Chunk", "v", "@type");
  typeOf("Record", "v", "@none");

  assert.equal(resolveLabel("Entity", { name: "Kissimmee", kind: "city" }), "city");
  assert.equal(resolveLabel("Chunk", { name: "x" }), "Chunk");
  assert.equal(resolveLabel("Record", { title: "Florida atlas" }), "");
});

test("a type that was given no label long ago (a stored empty choice) stays unlabelled", () => {
  reset("@auto");
  typeOf("Entity", "v", "");

  assert.equal(resolveLabel("Entity", { name: "Kissimmee" }), "");
});

test("a type can ask for the automatic label itself, even while the default is none", () => {
  reset("@none");
  typeOf("Entity", "v", "@auto");

  assert.equal(resolveLabel("Entity", { name: "Kissimmee" }), "Kissimmee");
});

// ----- edges -----

test("the automatic default labels vertices only: an edge stays unlabelled", () => {
  reset("@auto");
  typeOf("MENTIONS", "e");

  assert.equal(resolveLabel("MENTIONS", { name: "an edge with a name" }), "");
  assert.equal(graphLabelSetting(undefined, "@auto", "e"), "@none");
  assert.equal(graphLabelSetting(undefined, "@auto", "v"), "@auto");
});

test("an edge type that asks for a label still gets it, and a chosen default applies to edges too", () => {
  reset("@auto");
  typeOf("MENTIONS", "e", "@auto");
  assert.equal(resolveLabel("MENTIONS", { name: "supports" }), "supports");

  reset("name");
  typeOf("MENTIONS", "e");
  assert.equal(resolveLabel("MENTIONS", { name: "supports" }), "supports", "a default somebody chose is theirs to apply");
});

// ----- limits -----

test("a long automatic label is cut like any other and the full text stays available", () => {
  reset("@auto");
  typeOf("Entity", "v");
  const long = "x".repeat(60);

  assert.equal(resolveLabel("Entity", { name: long }), "x".repeat(45) + "...");
  assert.equal(resolveFullLabel("Entity", { name: long }), long);
});
