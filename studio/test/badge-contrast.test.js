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
 *
 * @author robfrank (ro.franchini@gmail.com)
 */

// Regression test for issue #15369: several Studio badges put white text on mid-tone backgrounds (type badges in the
// sidebar, the type category badge, the API method pills) and the Server tab printed its error and warning counts in
// plain red and orange, all below the WCAG AA minimum of 4.5:1 for small text. The token change of #15363 did not
// reach them because they are hard-coded colors. This test computes the WCAG contrast ratio of every one of them.
//
// Run with:
//
//     node --test studio/test/badge-contrast.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const STATIC_DIR = path.join(__dirname, "..", "src", "main", "resources", "static");
const read = (rel) => fs.readFileSync(path.join(STATIC_DIR, rel), "utf8");

const databaseJs = read("js/studio-database.js");
const timeseriesJs = read("js/studio-timeseries.js");
const clusterJs = read("js/studio-cluster.js");
const graphJs = read("js/studio-graph.js");
const serverHtml = read("server.html");
const css = read("css/studio.css");
const tokensCss = read("css/arcadedb-tokens.css");

const AA = 4.5;
const WHITE = "#ffffff";

function relativeLuminance(hex) {
  let h = hex.replace("#", "").toLowerCase();
  if (h.length === 3) h = h[0] + h[0] + h[1] + h[1] + h[2] + h[2];
  assert.match(h, /^[0-9a-f]{6}$/, "not a 6-digit hex color: " + hex);
  const channel = (i) => {
    const v = parseInt(h.substr(i, 2), 16) / 255;
    return v <= 0.03928 ? v / 12.92 : Math.pow((v + 0.055) / 1.055, 2.4);
  };
  return 0.2126 * channel(0) + 0.7152 * channel(2) + 0.0722 * channel(4);
}

function contrast(a, b) {
  const la = relativeLuminance(a);
  const lb = relativeLuminance(b);
  return (Math.max(la, lb) + 0.05) / (Math.min(la, lb) + 0.05);
}

function assertAA(fg, bg, what) {
  const ratio = contrast(fg, bg);
  assert.ok(ratio >= AA, what + ": " + fg + " on " + bg + " is " + ratio.toFixed(2) + ":1, below " + AA + ":1");
}

// Returns the body of the first CSS rule whose selector list is exactly `selector`.
function cssRule(source, selector) {
  const escaped = selector.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const m = new RegExp("(^|\\n)" + escaped + "\\s*\\{([^}]*)\\}").exec(source);
  assert.ok(m, "CSS rule not found: " + selector);
  return m[2];
}

function cssDeclaration(body, property) {
  const m = new RegExp("(^|[;\\s])" + property + "\\s*:\\s*([^;]+);").exec(body);
  return m ? m[2].replace(/!important/, "").trim() : null;
}

test("the contrast helper reproduces the ratios measured in the issue", () => {
  // Pins the formula: these are the numbers the reporter read in the browser on the old colors.
  assert.equal(contrast(WHITE, "#3b82f6").toFixed(2), "3.68");
  assert.equal(contrast(WHITE, "#f97316").toFixed(2), "2.80");
  assert.equal(contrast(WHITE, "#28a745").toFixed(2), "3.13");
  assert.equal(contrast(WHITE, "#007bff").toFixed(2), "3.98");
  assert.equal(contrast("#ffa500", WHITE).toFixed(2), "1.97");
});

test("every sidebar type badge color keeps white text at 4.5:1", () => {
  const m = /var sidebarBadgeColors = (\{[\s\S]*?\});/.exec(databaseJs);
  assert.ok(m, "sidebarBadgeColors not found in studio-database.js");
  const palettes = new Function("return " + m[1])();
  // The scan still reaches every section the sidebar and the materialized view list draw from.
  assert.deepEqual(Object.keys(palettes).sort(), ["document", "edge", "materializedView", "timeseries", "vertex"]);
  for (const [section, colors] of Object.entries(palettes)) {
    assert.ok(colors.length > 0, section + " palette is empty");
    for (const color of colors)
      assertAA(WHITE, color, "sidebar badge (" + section + ")");
  }

  const badge = cssRule(css, ".sidebar-badge");
  assert.equal(cssDeclaration(badge, "color"), "#fff");
});

test("sidebar badge colors are not altered by opacity or a filter, at rest or on hover", () => {
  // Both lower the contrast the palette test above measures: opacity blends the badge with the page, and a filter such
  // as brightness() dims the white text together with the background.
  for (const selector of [".sidebar-badge", ".sidebar-badge:hover", ".sidebar-badge-name", ".sidebar-badge-count"]) {
    const rule = cssRule(css, selector);
    assert.equal(cssDeclaration(rule, "opacity"), null, selector + " sets an opacity");
    assert.equal(cssDeclaration(rule, "filter"), null, selector + " sets a filter");
  }
});

test("the type category badge colors keep white text at 4.5:1", () => {
  const m = /let catColor = ([^;]+);/.exec(databaseJs);
  assert.ok(m, "catColor not found in studio-database.js");
  const colors = m[1].match(/#[0-9a-fA-F]{6}/g);
  assert.equal(colors.length, 4, "expected one color each for vertex, edge, timeseries and document");
  for (const color of colors)
    assertAA(WHITE, color, "db-type-category-badge");

  const ts = /class='db-type-category-badge' style='background-color:(#[0-9a-fA-F]{6});'/.exec(timeseriesJs);
  assert.ok(ts, "time series category badge not found in studio-timeseries.js");
  assertAA(WHITE, ts[1], "time series db-type-category-badge");
  assert.equal(cssDeclaration(cssRule(css, ".db-type-category-badge"), "color"), "#fff");
});

test("every API method pill keeps white text at 4.5:1", () => {
  assert.equal(cssDeclaration(cssRule(css, ".api-method"), "color"), "#fff");
  for (const method of ["get", "post", "put", "delete"]) {
    const bg = cssDeclaration(cssRule(css, ".api-method-" + method), "background-color");
    assert.ok(bg, "no background for .api-method-" + method);
    assertAA(WHITE, bg, ".api-method-" + method);
  }
});

test("the danger, warning, info and success text tokens pass 4.5:1 on every background of both themes", () => {
  const light = cssRule(css, ":root");
  const dark = cssRule(css, '[data-theme="dark"]');
  for (const [theme, body] of [["light", light], ["dark", dark]]) {
    // Studio's names point at the shared --adb-* tokens (css/arcadedb-tokens.css), so follow var() to a color.
    const sharedBody = cssRule(tokensCss, theme === "light" ? ":root" : ':root[data-theme="dark"]');
    const resolve = (v) => {
      const value = cssDeclaration(body, v) || cssDeclaration(light, v) || cssDeclaration(sharedBody, v);
      assert.ok(value, theme + " theme does not define " + v);
      const ref = /^var\((--[\w-]+)\)$/.exec(value);
      if (ref) return resolve(ref[1]);
      return value === "white" ? WHITE : value.replace(/\s*\/\*.*$/, "");
    };
    for (const token of ["--text-danger", "--text-warning", "--text-info", "--text-success"])
      for (const bg of ["--bg-page", "--bg-card", "--bg-sidebar", "--bg-active-tab"])
        assertAA(resolve(token), resolve(bg), theme + " " + token + " on " + bg);
    // The success color also marks the editable setting values in the settings tables, whose rows highlight on hover.
    assertAA(resolve("--text-success"), resolve("--table-hover"), theme + " --text-success on --table-hover");
  }
  assert.equal(cssDeclaration(cssRule(css, ".studio-text-danger"), "color"), "var(--text-danger)");
  assert.equal(cssDeclaration(cssRule(css, ".studio-text-warning"), "color"), "var(--text-warning)");
  assert.equal(cssDeclaration(cssRule(css, ".studio-text-info"), "color"), "var(--text-info)");
  // The setting links are anchors: the rule must outrank the generic "a, a:visited" link color.
  assert.equal(cssDeclaration(cssRule(css, ".studio-text-success,\na.studio-text-success,\na.studio-text-success:visited"), "color"),
    "var(--text-success)");
});

test("the Server tab event counts use the themed tokens, not inline red, orange or blue", () => {
  for (const [id, cls] of [["summErrors", "studio-text-danger"], ["summWarnings", "studio-text-warning"], ["summInfo", "studio-text-info"]]) {
    const m = new RegExp("<span([^>]*)id=\"" + id + "\"").exec(serverHtml);
    assert.ok(m, id + " not found in server.html");
    assert.ok(m[1].includes('class="' + cls + '"'), id + " should carry " + cls + ": " + m[1]);
    assert.doesNotMatch(m[1], /[^-]color\s*:/, id + " still sets an inline color: " + m[1]);
  }
});

test("cluster, graph import and settings text does not use plain orange, crimson, red or green", () => {
  const serverJs = read("js/studio-server.js");
  assert.doesNotMatch(clusterJs, /color\s*:\s*(orange|crimson|red)\b/);
  assert.doesNotMatch(clusterJs, /lagColor/);
  assert.doesNotMatch(graphJs, /importStatus"\)\.html\("<span style='color:\s*(red|green)/);
  for (const [name, source] of [["studio-database.js", databaseJs], ["studio-server.js", serverJs]])
    assert.doesNotMatch(source, /style='color:\s*green;'/, name + " still prints a setting value in plain green");
});
