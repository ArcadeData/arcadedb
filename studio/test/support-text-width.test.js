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

// Regression test for issue #15370: the prose of the Support page had no width limit, so on a 1280 to 1920 px window a
// paragraph ran to 104-191 characters per line. The text blocks (the <p> and the block .support-hint) of the status
// card, the Issues view and the support popups are now capped at a readable measure, while the cards, tables and the
// AI Assistant chat keep the full width.
//
// The line length itself needs a real browser; these tests check the stylesheet rule that sets it.
//
// Run with:
//
//     node --test studio/test/support-text-width.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const STATIC_DIR = path.join(__dirname, "..", "src", "main", "resources", "static");
const css = fs.readFileSync(path.join(STATIC_DIR, "css", "studio.css"), "utf8").replace(/\/\*[\s\S]*?\*\//g, "");
const supportHtml = fs.readFileSync(path.join(STATIC_DIR, "support.html"), "utf8");
const supportJs = fs.readFileSync(path.join(STATIC_DIR, "js", "studio-support.js"), "utf8");

// Every rule of the stylesheet as { selectors: [...], body }
const rules = css
  .split("}")
  .filter((r) => r.includes("{"))
  .map((r) => {
    const brace = r.indexOf("{");
    return {
      selectors: r
        .substring(0, brace)
        .split(",")
        .map((s) => s.trim().replace(/\s+/g, " ")),
      body: r.substring(brace + 1),
    };
  });

function maxWidthChOf(selector) {
  const rule = rules.find((r) => r.selectors.includes(selector) && /max-width\s*:/.test(r.body));
  if (!rule) return null;
  const m = /max-width\s*:\s*([\d.]+)ch/.exec(rule.body);
  return m ? parseFloat(m[1]) : NaN;
}

// The containers of the Support page that hold prose: the popups are moved to the body, so they are not under the tab
const PROSE_CONTAINERS = ["#supportSection", "#supportViewIssues", ".support-modal"];

test("the containers the rule names are the ones the Support page renders", () => {
  assert.match(supportHtml, /id="supportSection"/);
  assert.match(supportHtml, /id="supportViewIssues"/);
  assert.match(supportHtml, /class="modal fade support-modal" id="supportIssueModal"/);
  assert.match(supportHtml, /class="modal fade support-modal" id="supportPublicModal"/);
  // THE SCAN STILL REACHES THE LONG PROSE OF THE ISSUE: the status card text and the issue-form hint
  assert.match(supportJs, /'<p style="font-size: 0\.88rem;">Connect this server to the <b>workspace<\/b>/);
  assert.match(supportJs, /'<p class="support-hint mb-3">Describe the problem/);
});

test("the paragraphs and the block hints of the Support page are capped at a readable measure", () => {
  for (const container of PROSE_CONTAINERS) {
    for (const element of ["p", "div.support-hint"]) {
      const selector = container + " " + element;
      const ch = maxWidthChOf(selector);
      assert.notEqual(ch, null, "no max-width for " + selector + ": its lines run across the whole window");
      assert.ok(ch >= 45 && ch <= 80, selector + " must be capped between 45ch and 80ch, found " + ch + "ch");
    }
  }
});

test("a capped block that is centered stays centered", () => {
  for (const container of PROSE_CONTAINERS)
    for (const selector of [container + " .text-center p", container + " .support-empty div.support-hint", container + " div.support-hint.text-center"]) {
      const rule = rules.find((r) => r.selectors.includes(selector));
      assert.ok(rule, "no centering rule for " + selector);
      assert.match(rule.body, /margin-left\s*:\s*auto/);
      assert.match(rule.body, /margin-right\s*:\s*auto/);
    }
});

test("the layout blocks and the AI Assistant chat keep the full width", () => {
  for (const r of rules) {
    if (!/max-width\s*:\s*[\d.]+ch/.test(r.body)) continue;
    for (const s of r.selectors) {
      assert.ok(!/#tab-support\b|#supportViewAi|\.ai-message/.test(s), "the measure must not reach the chat or the whole tab: " + s);
      assert.ok(!/(^|\s)\.support-(card|table|tabs|ai-toolbar|view)$/.test(s), "a layout block must not be capped: " + s);
    }
  }
});
