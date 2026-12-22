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

// A toast (showNotification() in js/studio-notify.js) and the title of a modal (globalAlert, globalConfirm, globalPrompt)
// are put on the page as TEXT (textContent): they show exactly the characters they are given. Many call sites still
// HTML-escaped what they passed, from the days the text was written as HTML, so a name with an &, a < or a quote was
// shown as its entity (`Property 'a&amp;b' created`) and a failed save in the record editor showed the server's JSON
// answer with every quote as `&quot;`. A toast message carrying markup of its own (`<br><small>File: ...</small>`) showed
// the tags.
//
// Three checks: the contract (the toast shows the text it is given), the record editor's failure path run for real, and
// the invariant over every call site. Run with:
//
//     node --test studio/test/toast-text-not-html.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const JS_DIR = path.join(__dirname, "..", "src", "main", "resources", "static", "js");
const read = (name) => fs.readFileSync(path.join(JS_DIR, name), "utf8");
const notifySrc = read("studio-notify.js");
const utilsSrc = read("studio-utils.js");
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

test("a toast shows the characters it is given", () => {
  const toasts = [];
  const element = () => {
    const children = {};
    return {
      className: "",
      attributes: {},
      setAttribute(name, value) {
        this.attributes[name] = value;
      },
      set innerHTML(html) {
        children[".toast-header strong"] = { textContent: "" };
        children[".toast-body"] = { textContent: "" };
      },
      querySelector: (selector) => children[selector],
      addEventListener() {},
      remove() {},
    };
  };
  const container = { appendChild: (toast) => toasts.push(toast) };
  const sandbox = {
    document: { getElementById: () => container, createElement: element },
    bootstrap: { Toast: function () { this.show = () => {}; } },
    isToastReady: true,
    notificationQueue: [],
  };
  vm.runInNewContext(extractFn(notifySrc, "showNotification") + "\nshowNotification(\"T&C <x>\", \"Property 'a&b' created on \\\"c\\\"\", \"success\");", sandbox);
  assert.equal(toasts.length, 1);
  assert.equal(toasts[0].querySelector(".toast-header strong").textContent, "T&C <x>");
  assert.equal(toasts[0].querySelector(".toast-body").textContent, "Property 'a&b' created on \"c\"");
});

test("a failed save in the record editor shows the server's error as text, not as escaped JSON", () => {
  const notified = [];
  const response =
    '{"error":"Found duplicate key in index","detail":"Duplicated key [a<b>] found on index \'Person[name]\' already assigned to record #4:0"}';
  const sandbox = {
    JSON: JSON,
    globalRecordEditorState: { rid: "#4:1", originalProperties: { name: "x" }, properties: { name: "a<b>" } },
    syncRecordEditorFields() {},
    getCurrentDatabase: () => "db",
    encodeDatabaseName: (n) => n,
    globalCredentials: "Basic x",
    globalNotify: (title, message, type) => notified.push({ title, message, type }),
    cancelRecordEditor() {},
    $: {
      ajax() {
        const chain = {
          done: () => chain,
          fail(callback) {
            callback({ responseText: response });
            return chain;
          },
        };
        return chain;
      },
    },
  };
  const code = [
    extractFn(utilsSrc, "escapeHtml"),
    extractFn(utilsSrc, "quoteSqlName"),
    extractFn(utilsSrc, "globalErrorNotification"),
    extractFn(utilsSrc, "globalNotifyError"),
    extractFn(editorSrc, "recordEditorDisplayValue"),
    extractFn(editorSrc, "recordEditorSqlValue"),
    extractFn(editorSrc, "buildRecordEditorUpdate"),
    extractFn(editorSrc, "saveRecordEditor"),
    "saveRecordEditor();",
  ].join("\n");
  vm.runInNewContext(code, sandbox);
  assert.equal(notified.length, 1);
  assert.equal(notified[0].title, "Found duplicate key in index");
  assert.equal(notified[0].message, "Duplicated key [a<b>] found on index 'Person[name]' already assigned to record #4:0");
  assert.equal(notified[0].type, "danger");
});

// The text of every call of `fn` in `src` whose arguments are all of the call (globalNotify) or only the first one (the
// modals: their body is HTML, their title is text).
function callsOf(src, fn, firstArgumentOnly) {
  const calls = [];
  let i = 0;
  while ((i = src.indexOf(fn + "(", i)) >= 0) {
    if (src.substring(i - 9, i) === "function ") {
      i++;
      continue;
    }
    let depth = 0;
    let quote = null;
    let end = -1;
    let firstEnd = -1;
    for (let j = i + fn.length; j < src.length; j++) {
      const c = src[j];
      if (quote) {
        if (c === "\\") j++;
        else if (c === quote) quote = null;
      } else if (c === '"' || c === "'" || c === "`") quote = c;
      else if (c === "(" || c === "[" || c === "{") depth++;
      else if (c === ")" || c === "]" || c === "}") {
        depth--;
        if (depth === 0) {
          end = j;
          break;
        }
      } else if (c === "," && depth === 1 && firstEnd < 0) firstEnd = j;
    }
    if (end < 0) break;
    const text = src.substring(i, firstArgumentOnly && firstEnd >= 0 ? firstEnd : end + 1);
    calls.push({ line: src.substring(0, i).split("\n").length, text: text.replace(/\s+/g, " ") });
    i = end;
  }
  return calls;
}

test("no toast and no modal title is HTML-escaped or carries markup", () => {
  const offenders = [];
  for (const file of fs.readdirSync(JS_DIR).filter((f) => f.endsWith(".js"))) {
    const src = read(file);
    const calls = [];
    for (const call of callsOf(src, "globalNotify", false)) calls.push(call);
    for (const fn of ["globalAlert", "globalConfirm", "globalPrompt"]) for (const call of callsOf(src, fn, true)) calls.push(call);
    for (const call of calls) {
      if (/escapeHtml\(/.test(call.text) || /<\/?(b|br|small|i|strong|em)>/.test(call.text)) offenders.push(file + ":" + call.line + " " + call.text.substring(0, 120));
    }
  }
  assert.deepEqual(offenders, [], "text sinks given HTML-escaped text or markup:\n" + offenders.join("\n"));
});
