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

// Import > Settings and Import > Graph (JSON) save the imported appearance settings in the browser (#15661), so what a file
// says about a type outlives the session. The record editor's Appearance section then builds HTML from those values: the
// sizes went into the markup as they were, so a file with `"borderSize": "1' autofocus x='"` put its own attributes into the
// section every time the type was opened. Only a number goes into the markup now.
//
// @author Luca Garulli (l.garulli@arcadedata.com)
//
// Run with:
//
//     node --test studio/test/graph-appearance-imported-values.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const JS = path.join(__dirname, "..", "src", "main", "resources", "static", "js");
const editorSrc = fs.readFileSync(path.join(JS, "studio-record-editor.js"), "utf8");
const utilsSrc = fs.readFileSync(path.join(JS, "studio-utils.js"), "utf8");
const widgetSrc = fs.readFileSync(path.join(JS, "studio-graph-widget.js"), "utf8");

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

// The Appearance section of `type`, built from the style the browser holds for it.
function appearanceOf(style) {
  const factory = new Function(
    "globalGraphSettings",
    "globalGraphPropertiesPerType",
    "globalBgColors",
    "globalStorageLoad",
    "globalStorageSave",
    "studioAction",
    [
      "function saveGraphTypeStyles() {}",
      extractFn(utilsSrc, "escapeHtml"),
      extractFn(utilsSrc, "ownProperty"),
      extractFn(widgetSrc, "getOrCreateStyleTypeAttrib"),
      extractFn(widgetSrc, "graphDefaultLabelPosition"),
      extractFn(widgetSrc, "graphLabelSetting"),
      extractFn(widgetSrc, "graphDefaultLabelSetting"),
      'var GRAPH_LABEL_AUTO = "@auto"; var GRAPH_LABEL_NONE = "@none"; var GRAPH_LABEL_AUTO_PROPERTIES = ["name", "title", "label"];',
      extractFn(editorSrc, "renderGraphAppearanceSection"),
      extractFn(editorSrc, "renderColorSelect"),
      extractFn(editorSrc, "renderPositionSelect"),
      "return renderGraphAppearanceSection;",
    ].join("\n"),
  );
  const render = factory({ types: { T: style } }, {}, ["gray", "orange"], (key, fallback) => fallback, () => {}, () => "");
  return render("T", "#1:0");
}

const HOSTILE = "1' autofocus onfocus='x";

test("a vertex style with a hostile border size puts nothing but a number in the markup", () => {
  const html = appearanceOf({ element: "v", borderSize: HOSTILE, shapeSize: HOSTILE });

  assert.ok(html.includes("id='geBorderSize' value='1'"), "the border size is read as the number it starts with");
  assert.ok(!html.includes("autofocus"), "nothing of the imported text is in the markup");
});

test("an edge style with a hostile line width puts nothing but a number in the markup", () => {
  const html = appearanceOf({ element: "e", shapeSize: HOSTILE });

  assert.ok(html.includes("id='geShapeSize' value='1'"), "the line width is read as the number it starts with");
  assert.ok(!html.includes("autofocus"), "nothing of the imported text is in the markup");
});

test("the sizes of a style are shown as they were", () => {
  const vertex = appearanceOf({ element: "v", borderSize: 4, shapeSize: "120px" });
  assert.ok(vertex.includes("id='geBorderSize' value='4'"));
  assert.ok(vertex.includes("id='geShapeSize' value='120'"));

  const edge = appearanceOf({ element: "e", shapeSize: "7" });
  assert.ok(edge.includes("id='geShapeSize' value='7'"));
  assert.ok(edge.includes(">7px</span>"));
});

test("a style without sizes shows the defaults", () => {
  assert.ok(appearanceOf({ element: "v" }).includes("id='geBorderSize' value='1'"));
  assert.ok(appearanceOf({ element: "e" }).includes("id='geShapeSize' value='1'"));
});
