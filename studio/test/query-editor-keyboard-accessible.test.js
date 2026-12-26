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

// Regression test for issue #15381 (children #15368 and #15365), keyboard accessibility of the Studio query editor:
//
// - #15368, WCAG 2.1.2 "No Keyboard Trap": Tab indents inside the CodeMirror query editor and Escape did nothing, so a
//   keyboard user who reached the editor could never leave it. Escape now arms a release: the next Tab or Shift-Tab is
//   left to the browser (CodeMirror skips an event marked codemirrorIgnore), which moves focus in the page's order.
// - #15365, WCAG 2.4.7 "Focus Visible": bare Bootstrap .btn buttons, the sidebar type filter, the other inputs that set
//   outline: none and the editor itself showed no focus ring. studio.css now ends with one shared ring for all of them.
//
// The key handling is exercised through the real handler extracted from js/studio-query.js, driven by the same event
// sequence a browser delivers to CodeMirror's "keydown" signal. Run with:
//
//     node --test studio/test/query-editor-keyboard-accessible.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const STATIC_DIR = path.join(__dirname, "..", "src", "main", "resources", "static");
const querySrc = fs.readFileSync(path.join(STATIC_DIR, "js", "studio-query.js"), "utf8");
const queryHtml = fs.readFileSync(path.join(STATIC_DIR, "query.html"), "utf8");
const css = fs.readFileSync(path.join(STATIC_DIR, "css", "studio.css"), "utf8");
const tokensCss = fs.readFileSync(path.join(STATIC_DIR, "css", "arcadedb-tokens.css"), "utf8");

function extractFn(source, name) {
  const start = source.indexOf("function " + name + "(");
  if (start < 0) throw new Error("function not found: " + name);
  let i = source.indexOf("{", start);
  let depth = 1;
  i++;
  while (i < source.length && depth > 0) {
    const c = source[i];
    if (c === "{") depth++;
    else if (c === "}") depth--;
    i++;
  }
  return source.substring(start, i);
}

eval(extractFn(querySrc, "installEditorFocusRelease"));
eval(extractFn(querySrc, "editorFocusReleaseKeydown"));

// A CodeMirror stand-in that keeps what the real one exposes to the handler: state, registered handlers and the input
// field. press() mirrors onKeyDown(): the "keydown" handlers run first and a codemirrorIgnore result means CodeMirror
// leaves the key to the browser (for Tab, a focus move); otherwise the key map handles it (for Tab, an indent).
function newEditor() {
  const handlers = {};
  const attributes = {};
  const cm = {
    state: {},
    on: function (event, fn) {
      (handlers[event] = handlers[event] || []).push(fn);
    },
    getInputField: function () {
      return {
        setAttribute: function (name, value) {
          attributes[name] = value;
        },
      };
    },
  };
  installEditorFocusRelease(cm);
  return {
    cm: cm,
    attributes: attributes,
    press: function (key, modifiers) {
      const e = Object.assign({ key: key, shiftKey: false, ctrlKey: false, altKey: false, metaKey: false }, modifiers || {});
      for (const fn of handlers.keydown || []) fn(cm, e);
      return e.codemirrorIgnore === true ? "browser" : "editor";
    },
    blur: function () {
      for (const fn of handlers.blur || []) fn(cm);
    },
  };
}

test("Tab keeps indenting inside the editor until Escape is pressed", () => {
  const ed = newEditor();
  for (let i = 0; i < 5; i++) assert.equal(ed.press("Tab"), "editor", "Tab press " + (i + 1) + " stays in the editor");
  assert.equal(ed.press("Tab", { shiftKey: true }), "editor", "Shift-Tab stays in the editor");
});

test("Escape then Tab leaves the editor to the browser's focus move", () => {
  const ed = newEditor();
  ed.press("Tab");
  ed.press("Escape");
  assert.equal(ed.press("Tab"), "browser");
});

test("Escape then Shift+Tab moves focus backwards, the Shift keydown does not disarm it", () => {
  const ed = newEditor();
  ed.press("Escape");
  assert.equal(ed.press("Shift", { shiftKey: true }), "editor");
  assert.equal(ed.press("Tab", { shiftKey: true }), "browser");
});

test("the release is one-shot: back in the editor, Tab indents again", () => {
  const ed = newEditor();
  ed.press("Escape");
  assert.equal(ed.press("Tab"), "browser");
  assert.equal(ed.press("Tab"), "editor");
});

test("typing after Escape disarms the release so Tab indents", () => {
  const ed = newEditor();
  ed.press("Escape");
  ed.press("a");
  assert.equal(ed.press("Tab"), "editor");
});

test("leaving the editor disarms the release", () => {
  const ed = newEditor();
  ed.press("Escape");
  ed.blur();
  assert.equal(ed.press("Tab"), "editor");
});

test("Escape that closes the autocomplete popup does not arm the release", () => {
  const ed = newEditor();
  ed.cm.state.completionActive = { widget: {} };
  ed.press("Escape");
  ed.cm.state.completionActive = null; // show-hint's own Esc binding closed the popup
  assert.equal(ed.press("Tab"), "editor");
  // the popup is gone: the next Escape arms the release
  ed.press("Escape");
  assert.equal(ed.press("Tab"), "browser");
});

test("a completion that matched nothing (no popup) is closed by Escape, which arms the release", () => {
  // show-hint keeps completionActive set with no widget, and so with no Esc binding, when the prefix matches nothing
  const ed = newEditor();
  let closed = false;
  ed.cm.state.completionActive = {
    widget: null,
    close: function () {
      closed = true;
      ed.cm.state.completionActive = null;
    },
  };
  ed.press("Escape");
  assert.equal(closed, true, "the popup-less completion was closed");
  assert.equal(ed.press("Tab"), "browser");
});

test("a modified Tab after Escape is not taken as the release", () => {
  for (const modifier of ["ctrlKey", "altKey", "metaKey"]) {
    const ed = newEditor();
    ed.press("Escape");
    assert.equal(ed.press("Tab", { [modifier]: true }), "editor", modifier + "+Tab");
  }
});

test("the editor's input is described by a hint naming the release keys", () => {
  const ed = newEditor();
  const id = ed.attributes["aria-describedby"];
  assert.equal(id, "queryEditorKeyboardHint");
  const m = new RegExp('<span id="' + id + '" class="visually-hidden">([^<]+)</span>').exec(queryHtml);
  assert.ok(m, "query.html carries the hint element #" + id);
  assert.match(m[1], /Escape/);
  assert.match(m[1], /Tab/);
});

test("renderCodeEditor installs the focus release on the editor it creates", () => {
  assert.match(extractFn(querySrc, "renderCodeEditor"), /installEditorFocusRelease\(editor\)/);
});

// --- Focus ring (#15365) -----------------------------------------------------------------------------------------

// Returns the declarations of the last rule whose selector list contains the given selector exactly.
function lastRuleFor(selector) {
  const rules = [...css.replace(/\/\*[\s\S]*?\*\//g, "").matchAll(/([^{}]+)\{([^}]*)\}/g)];
  let found = null;
  for (const r of rules) {
    const selectors = r[1].split(",").map((s) => s.trim().replace(/\s+/g, " "));
    if (selectors.includes(selector)) found = { index: r.index, body: r[2] };
  }
  return found;
}

function lastOutlineRuleIndex(selector) {
  const rules = [...css.replace(/\/\*[\s\S]*?\*\//g, "").matchAll(/([^{}]+)\{([^}]*)\}/g)];
  let index = -1;
  for (const r of rules) {
    const selectors = r[1].split(",").map((s) => s.trim().replace(/\s+/g, " "));
    if (selectors.some((s) => s.startsWith(selector)) && /outline\s*:/.test(r[2])) index = r.index;
  }
  return index;
}

const RINGED = [
  // bare .btn: Bootstrap 5 only draws a focus ring for its variant classes
  [".btn:focus-visible", ".btn"],
  // the sidebar type filter, #queryTypeFilter
  [".sidebar-filter-input:focus-visible", ".sidebar-filter-input"],
  [".history-search:focus-visible", ".history-search"],
  [".searchable-db-select .db-search-input:focus-visible", ".searchable-db-select .db-search-input"],
  [".api-playground-input:focus-visible", ".api-playground-input"],
  [".api-playground-body-editor:focus-visible", ".api-playground-body-editor"],
  ['#globalModal .modal-body textarea:focus-visible', "#globalModal .modal-body textarea"],
  // the query editor: its focused input is a hidden textarea, so the ring goes on the editor box
  [".CodeMirror.CodeMirror-focused", ".CodeMirror"],
];

for (const [selector, base] of RINGED) {
  test("focused " + base + " draws a visible outline ring", () => {
    const rule = lastRuleFor(selector);
    assert.ok(rule, "studio.css has a rule for " + selector);
    assert.match(rule.body, /outline\s*:\s*2px solid var\(--color-brand-border\)/, selector + " draws a 2px outline");
    // the ring must come after every earlier rule that sets an outline on the same element (outline: none), since
    // those have the same specificity and the later one wins
    assert.equal(lastOutlineRuleIndex(base), rule.index, "no later rule overrides the outline of " + base);
  });
}

// WCAG 1.4.11 asks 3:1 for a focus indicator against what surrounds it: the ring colour against the page background
function luminance(hex) {
  const c = [1, 3, 5].map((i) => parseInt(hex.substr(i, 2), 16) / 255).map((v) => (v <= 0.03928 ? v / 12.92 : Math.pow((v + 0.055) / 1.055, 2.4)));
  return 0.2126 * c[0] + 0.7152 * c[1] + 0.0722 * c[2];
}

function contrast(a, b) {
  const la = luminance(a);
  const lb = luminance(b);
  return (Math.max(la, lb) + 0.05) / (Math.min(la, lb) + 0.05);
}

// The value the block of a scope gives to a custom property, or null.
function declared(source, scope, name) {
  const start = source.indexOf(scope + " {");
  assert.ok(start >= 0, "the stylesheet defines " + scope);
  const m = new RegExp("(?:^|[\\s;{])" + name + ":\\s*([^;]+);").exec(source.substring(start, source.indexOf("}", start)));
  return m ? m[1].trim() : null;
}

// The colour of a token in a theme. The names of Studio point at the shared --adb-* tokens (issue #15936), so var() is followed.
function token(theme, name) {
  const value =
    (theme === "dark" ? declared(css, '[data-theme="dark"]', name) : null) ||
    declared(css, ":root", name) ||
    declared(tokensCss, theme === "dark" ? ':root[data-theme="dark"]' : ":root", name);
  assert.ok(value, theme + " theme defines " + name);
  const reference = /^var\((--[\w-]+)\)$/.exec(value);
  if (reference) return token(theme, reference[1]);
  assert.match(value, /^#[0-9a-fA-F]{6}$/, theme + " theme defines " + name + " as a 6-digit colour");
  return value;
}

test("the ring keeps 3:1 contrast against the card background in both themes", () => {
  for (const theme of ["light", "dark"]) {
    const ring = token(theme, "--color-brand-border");
    const background = token(theme, "--bg-card");
    assert.ok(contrast(ring, background) >= 3, theme + " ring " + ring + " on " + background + " is " + contrast(ring, background).toFixed(2) + ":1");
  }
});
