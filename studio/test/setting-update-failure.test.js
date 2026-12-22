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

// "Update" in the Server Settings and Database Settings dialogs sent `set server setting <key> <value>` (or `set database
// setting`) and had no failure handler: a value the server refuses (400 "Value 'abc' is not valid for setting ... of type
// Integer") closed the dialog and showed nothing, so the user believed the setting was changed. Run with:
//
//     node --test studio/test/setting-update-failure.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const JS_DIR = path.join(__dirname, "..", "src", "main", "resources", "static", "js");
const read = (f) => fs.readFileSync(path.join(JS_DIR, f), "utf8");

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

const ERROR = '{"error":"Cannot execute command","detail":"Value \'abc\' is not valid for setting \'arcadedb.server.httpIoThreads\' of type Integer"}';

function run(file, fn, args) {
  const notified = [];
  const sent = [];
  const refreshed = [];
  const sandbox = {
    JSON: JSON,
    escapeHtml: (v) => String(v),
    globalCredentials: "Basic x",
    getCurrentDatabase: () => "db",
    // the dialog confirms at once
    globalPrompt: (title, html, label, callback) => callback(),
    $: () => ({ val: () => "abc", html() {} }),
    globalNotify: (title, message, type) => notified.push({ title, message, type }),
    displayServerSettings: () => refreshed.push("server"),
    displayDatabaseSettings: () => refreshed.push("database"),
    jQuery: {
      ajax(options) {
        sent.push(JSON.parse(options.data).command);
        const chain = {
          done: () => chain,
          fail(callback) {
            callback({ status: 400, responseText: ERROR });
            return chain;
          },
        };
        return chain;
      },
    },
  };
  vm.runInNewContext([extractFn(read("studio-utils.js"), "globalErrorNotification"), extractFn(read("studio-utils.js"), "globalNotifyError"), extractFn(read(file), fn), fn + "(" + args + ")"].join("\n"), sandbox);
  return { notified, sent, refreshed };
}

for (const [file, fn, command] of [
  ["studio-server.js", "updateServerSetting", "set server setting arcadedb.server.httpIoThreads abc"],
  ["studio-database.js", "updateDatabaseSetting", "set database setting db arcadedb.server.httpIoThreads abc"],
]) {
  test(fn + ": a value the server refuses is reported, and the displayed settings are not refreshed as if it had worked", () => {
    const r = run(file, fn, "'arcadedb.server.httpIoThreads', '4'");
    assert.deepEqual(r.sent, [command]);
    assert.equal(r.notified.length, 1);
    assert.equal(r.notified[0].type, "danger");
    assert.match(r.notified[0].message, /Value 'abc' is not valid/);
    assert.deepEqual(r.refreshed, []);
  });
}
