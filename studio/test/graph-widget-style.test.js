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

// How the graph view sizes its nodes, places their labels and picks the colours of the text (js/studio-graph-widget.js):
// the decisions that keep a graph of long ids from turning into a heap of overlapping bubbles, and that keep a label
// next to its node readable on both themes.
//
//     node --test studio/test/graph-widget-style.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const JS_DIR = path.join(__dirname, "..", "src", "main", "resources", "static", "js");
const widgetSrc = fs.readFileSync(path.join(JS_DIR, "studio-graph-widget.js"), "utf8");
const graphSrc = fs.readFileSync(path.join(JS_DIR, "studio-graph.js"), "utf8");

function extractFn(name) {
  const start = widgetSrc.indexOf("function " + name + "(");
  if (start < 0) throw new Error("function not found in studio-graph-widget.js: " + name);
  let i = widgetSrc.indexOf("{", start);
  let depth = 1;
  i++;
  while (i < widgetSrc.length && depth > 0) {
    const c = widgetSrc[i];
    if (c === "{") depth++;
    else if (c === "}") depth--;
    i++;
  }
  return widgetSrc.substring(start, i);
}

/** The functions under test, with the page globals they read: the settings, the per-type styles, the theme. */
function buildPage(types, settings) {
  const names = [
    "graphEdgeLabelsHidden",
    "graphNodeSize",
    "graphInsideLabelSize",
    "graphLabelIsInside",
    "graphVertexSize",
    "graphDefaultLabelPosition",
    "graphParseColor",
    "graphRelativeLuminance",
    "graphContrastRatio",
    "graphContrastColor",
    "graphResolveColor",
    "graphReadableLabelColor",
  ];
  const constants = graphSrc.match(/var (GRAPH|PHYSICS)_[A-Z_]+ = [^;]+;/g).join("\n");
  const body =
    constants +
    "\nvar globalGraphColorCache = {};\nvar globalGraphTheme = { background: '#ffffff', label: '#222222' };\n" +
    "var globalGraphSettings = __settings;\n" +
    "function getOrCreateStyleTypeAttrib(type, attrib) { return (__types[type] || {})[attrib]; }\n" +
    names.map(extractFn).join("\n") +
    "\nreturn { " +
    names.join(", ") +
    ", globalGraphTheme };";
  return new Function("__types", "__settings", body)(types || {}, settings || { nodeSize: 25 });
}

test("a node is never bigger because of its label, only because it has edges", () => {
  const page = buildPage({ Record: {} });
  const leaf = page.graphVertexSize("Record", "R-1a2b3c4d5e6f.md", 1);
  const hash = page.graphVertexSize("Record", "5feceb66ffc86f38d952786c6d696c79c2dbc239dd4e9...", 1);

  assert.equal(leaf, hash, "a 17 and a 48 character label give the same size");
  assert.ok(page.graphVertexSize("Record", "x", 30) > leaf, "a node with 30 edges is bigger than a leaf");
});

test("node size: exact steps, a ceiling at 2.5 times the base, and any base size", () => {
  const page = buildPage();

  assert.equal(page.graphNodeSize(0, 25), 25, "no edges: the base size");
  assert.equal(page.graphNodeSize(1, 25), 33, "one edge: 25 * (1 + 0.3 * log2(2))");
  assert.equal(page.graphNodeSize(3, 25), 40, "three edges: 25 * (1 + 0.3 * log2(4))");
  assert.equal(page.graphNodeSize(31, 25), 63, "31 edges reach the ceiling: 25 * 2.5");
  assert.equal(page.graphNodeSize(5000, 25), 63, "and stay there");
  assert.equal(page.graphNodeSize(1, 40), 52, "the base size setting scales it");
  assert.equal(page.graphNodeSize(-3, 25), 25, "a negative or missing degree counts as none");
  assert.equal(page.graphNodeSize(undefined, 25), 25);
});

test("a size the user set for the type is the size of its nodes", () => {
  const page = buildPage({ Record: { shapeSize: 90 }, Other: { shapeSize: "data(size)" } });

  assert.equal(page.graphVertexSize("Record", "any label", 0), 90);
  assert.equal(page.graphVertexSize("Record", "any label", 500), 90, "whatever the degree");
  assert.equal(page.graphVertexSize("Other", "x", 0), 25, "a size that is not a number is not one");
});

test("a label the user put inside the node makes room for itself, a label next to it does not", () => {
  const page = buildPage({ Inside: { labelPosition: "center center" }, Outside: {}, Icon: { icon: "fa-x" } });
  const label = "R-1a2b3c4d5e6f.md"; // 17 characters

  assert.equal(page.graphVertexSize("Inside", label, 0), 25 + 6 * 17, "6 px per character");
  assert.equal(page.graphVertexSize("Inside", "a".repeat(100), 0), 25 * 8, "up to 8 times the base size");
  assert.equal(page.graphVertexSize("Outside", label, 0), 25);
  assert.equal(page.graphVertexSize("Icon", label, 0), 25, "an icon's label sits under it");
  assert.equal(page.graphVertexSize("Inside", "", 0), 25, "no label, nothing to make room for");
});

test("where a label goes when the type has no setting: under a vertex, on an edge", () => {
  const page = buildPage();

  assert.equal(page.graphDefaultLabelPosition("v"), "bottom center");
  assert.equal(page.graphDefaultLabelPosition("e"), "center center");
});

test("edge labels hide above 30 edges and not before", () => {
  const page = buildPage();

  assert.equal(page.graphEdgeLabelsHidden(30), false);
  assert.equal(page.graphEdgeLabelsHidden(31), true);
  assert.equal(page.graphEdgeLabelsHidden(0), false);
});

test("colours are parsed from the notations the browser reports", () => {
  const page = buildPage();

  assert.deepEqual(page.graphParseColor("rgb(30, 31, 34)"), [30, 31, 34]);
  assert.deepEqual(page.graphParseColor("rgba(0, 0, 0, 0.5)"), [0, 0, 0]);
  assert.deepEqual(page.graphParseColor("rgb(30 31 34)"), [30, 31, 34], "the space-separated form");
  assert.deepEqual(page.graphParseColor("#1e1f22"), [30, 31, 34]);
  assert.deepEqual(page.graphParseColor("#fff"), [255, 255, 255], "the short form");
  assert.equal(page.graphParseColor("white"), null, "a name is for the browser to resolve");
  assert.equal(page.graphParseColor("#12345"), null);
});

test("contrast: the WCAG ratio, and the label colour that reads better", () => {
  const page = buildPage();

  assert.equal(page.graphContrastRatio([0, 0, 0], [255, 255, 255]), 21);
  assert.equal(page.graphContrastRatio([10, 20, 30], [10, 20, 30]), 1);
  assert.equal(page.graphContrastColor("rgb(30, 31, 34)"), "#e6e6e6", "light text on a dark graph");
  assert.equal(page.graphContrastColor("rgb(255, 255, 255)"), "#222222", "dark text on a light graph");
  assert.equal(page.graphContrastColor("not a colour"), "#222222");
});

test("a type's own label colour is kept where it reads on the background and replaced where it does not", () => {
  const page = buildPage();

  page.globalGraphTheme.background = "#ffffff";
  page.globalGraphTheme.label = "#222222";
  assert.equal(page.graphReadableLabelColor("#003366"), "#003366", "a dark blue on white is the user's to keep");
  assert.equal(page.graphReadableLabelColor("#ffffff"), "#222222", "white on white is not readable: the white chosen for the circle's fill");

  page.globalGraphTheme.background = "#1e1f22";
  page.globalGraphTheme.label = "#e6e6e6";
  assert.equal(page.graphReadableLabelColor("#ffffff"), "#ffffff", "the same white is fine on a dark graph");
  assert.equal(page.graphReadableLabelColor("#003366"), "#e6e6e6", "and the dark blue is not");
});
