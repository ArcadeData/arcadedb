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

// Graph > Export > Settings did nothing: exportSettings() filled the #popup modal and then called $("#popup").modal()
// with no argument. Bootstrap 5's jQuery plugin only builds the Modal instance for a bare call; Bootstrap 4 showed it
// (its default was show: true), Bootstrap 5 dropped that option, so the dialog stayed display:none. Import > Settings
// already passed "show".
//
// Run with:
//
//     node --test studio/test/graph-export-settings.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const src = fs.readFileSync(path.join(__dirname, "..", "src", "main", "resources", "static", "js", "studio-graph.js"), "utf8");

function extractFn(name) {
  const start = src.indexOf("function " + name + "(");
  if (start < 0) throw new Error("function not found in studio-graph.js: " + name);
  let i = src.indexOf("{", start) + 1;
  let depth = 1;
  while (i < src.length && depth > 0) {
    const c = src[i++];
    if (c === "{") depth++;
    else if (c === "}") depth--;
  }
  return src.substring(start, i);
}

// Minimal jQuery double: records, per selector, the arguments of every modal() call.
function newJQuery(modalCalls) {
  return function (selector) {
    const wrapper = {
      html() {
        return wrapper;
      },
      text() {
        return wrapper;
      },
      val() {
        return "";
      },
      on() {
        return wrapper;
      },
      off() {
        return wrapper;
      },
      focus() {
        return wrapper;
      },
      modal(...args) {
        modalCalls.push({ selector, args });
        return wrapper;
      },
    };
    return wrapper;
  };
}

test("Export > Settings shows the #popup modal", () => {
  const modalCalls = [];
  const factory = new Function("$", "globalGraphSettings", "copyTextToClipboard", "globalNotify", "saveAs", "Blob", extractFn("exportSettings") + "; return exportSettings;");
  const exportSettings = factory(newJQuery(modalCalls), { types: {} }, async () => {}, () => {}, () => {}, Blob);

  exportSettings();

  // Bootstrap 5 shows a modal only for modal("show") (or modal(config) followed by show()); a bare modal() just builds it.
  assert.deepEqual(modalCalls, [{ selector: "#popup", args: ["show"] }]);
});
