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
 * @author lvca
 */

// The Server > Sessions, Server > Events and the server / database Settings tables show text the server reports: the
// metadata of a session (user, address, country, city, user agent), the fields of an event and the value of a setting.
// DataTables writes a cell as HTML unless the column has a render function, so every column built from such a value has
// to turn it into text itself. These tests run the real table builders of js/studio-server.js and js/studio-database.js
// against stand-ins for jQuery and DataTables that behave the same way, and check what each cell would put on the
// page. Run with:
//
//     node --test studio/test/server-tables-cell-text.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const JS_DIR = path.join(__dirname, "..", "src", "main", "resources", "static", "js");
const sources = {};

function sourceOf(file) {
  if (sources[file] === undefined) sources[file] = fs.readFileSync(path.join(JS_DIR, file), "utf8");
  return sources[file];
}

// Pulls one top-level `function name(...) {...}` out of a Studio source file by counting braces, as the sibling tests do.
function extractFn(file, name) {
  const src = sourceOf(file);
  const start = src.indexOf("function " + name + "(");
  if (start < 0) throw new Error("function not found in " + file + ": " + name);
  let i = src.indexOf("{", start);
  let depth = 1;
  i++;
  while (i < src.length && depth > 0) {
    const c = src[i];
    if (c === "{") depth++;
    else if (c === "}") depth--;
    i++;
  }
  if (depth !== 0) throw new Error("unbalanced braces while extracting " + name + ": reached end of file");
  return src.substring(start, i);
}

// A value made of markup, with every character that has to be escaped in text and in an attribute
const MARKUP = "<i title=\"a&b\" data-n='1'>text</i>";

/**
 * The state the table builders run against: stand-ins for jQuery and DataTables that record what each builder asks for,
 * and the real helper functions it calls.
 */
function newEnvironment(ajaxAnswer, globals) {
  const tables = {};
  const html = {};

  const answer = {
    done(callback) {
      callback(ajaxAnswer);
      return answer;
    },
    fail() {
      return answer;
    },
    always(callback) {
      callback(ajaxAnswer);
      return answer;
    },
  };

  const $ = function (selector) {
    const wrapper = {
      DataTable(config) {
        tables[selector] = config;
        return wrapper;
      },
      html(value) {
        if (value !== undefined) html[selector] = value;
        return wrapper;
      },
      val() {
        return null;
      },
      empty() {
        return wrapper;
      },
      hide() {
        return wrapper;
      },
      show() {
        return wrapper;
      },
      text() {
        return wrapper;
      },
    };
    return wrapper;
  };
  $.fn = { dataTable: { isDataTable: () => false } };

  const names = {
    "studio-utils.js": ["escapeHtml"],
    "studio-actions.js": ["studioAction", "studioEscapeAttr"],
    "studio-server.js": [
      "renderEscaped",
      "formatDateTime",
      "truncateUserAgent",
      "formatLocation",
      "loadServerSessions",
      "getServerEvents",
      "filterServerEvents",
      "displayServerSettings",
    ],
    "studio-database.js": ["displayDatabaseSettings"],
  };
  const all = [];
  let source = "";
  for (const file of Object.keys(names))
    for (const name of names[file]) {
      source += extractFn(file, name) + "\n";
      all.push(name);
    }

  const scope = Object.assign(
    {
      $: $,
      jQuery: { ajax: () => answer },
      STUDIO_ACTIONS: { has: () => true },
      globalCredentials: "Basic cm9vdDpyb290",
      globalNotifyError() {},
      getCurrentDatabase: () => "db",
      encodeDatabaseName: (name) => encodeURIComponent(name),
    },
    globals || {}
  );
  const keys = Object.keys(scope);
  const functions = new Function(
    ...keys,
    "let eventsData = null, comp = null, db = null;\n" + source + "\nreturn {" + all.join(",") + "};"
  )(...keys.map((k) => scope[k]));

  return { fn: functions, tables, html };
}

/**
 * What DataTables would put in each cell of a table built from `config`: the column's render function for the
 * "display" type, or the value itself when the column has none, because a cell is written as HTML.
 */
function displayedCells(config) {
  return config.data.map((row) =>
    config.columns.map((column, index) => {
      const value = row[index];
      const shown = column.render ? column.render(value, "display", row) : value;
      return shown == null ? "" : String(shown);
    })
  );
}

// Markup a table adds around a value itself
const OWN_WRAPPERS = /<\/?(span|a|b|code)\b[^>]*>/g;

function decodeEntities(text) {
  return text.replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&quot;/g, '"').replace(/&#039;/g, "'").replace(/&amp;/g, "&");
}

/** The cell is text: the only markup left in it is what the table wrapped around the value. */
function assertCellIsText(cell, context) {
  assert.ok(!cell.replace(OWN_WRAPPERS, "").includes("<"), context + ": the cell carries markup: " + cell);
  assert.ok(!cell.includes(MARKUP), context + ": the cell carries the value as markup: " + cell);
}

/** The cell shows exactly `expected` as text. */
function assertCellShows(cell, expected, context) {
  assertCellIsText(cell, context);
  assert.equal(decodeEntities(cell.replace(OWN_WRAPPERS, "")), expected, context);
}

test("the sessions table shows the metadata of a session as text", () => {
  const session = {
    token: "AU-1234567890abcdef",
    user: MARKUP,
    createdAt: 1700000000000,
    lastUpdate: 1700000001000,
    sourceIp: MARKUP,
    userAgent: MARKUP,
    country: MARKUP,
    city: MARKUP,
  };
  const env = newEnvironment({ result: [session] });
  env.fn.loadServerSessions();

  const config = env.tables["#serverSessions"];
  assert.ok(config, "the sessions table is built");
  const rows = displayedCells(config);
  assert.equal(rows.length, 1);

  const [user, created, lastActivity, ip, userAgent, location, token] = rows[0];
  assertCellShows(user, MARKUP, "user");
  assertCellIsText(created, "created");
  assertCellIsText(lastActivity, "last activity");
  assertCellShows(ip, MARKUP, "ip address");
  assertCellIsText(userAgent, "user agent");
  assertCellShows(location, MARKUP + ", " + MARKUP, "location");
  assertCellIsText(token, "token");
});

test("the sessions table shows a country or a city that stands alone as text", () => {
  const base = { token: "AU-abc", user: "root", createdAt: 1700000000000, lastUpdate: 1700000001000, sourceIp: "10.0.0.1", userAgent: "Chrome/120" };
  const env = newEnvironment({ result: [Object.assign({ country: MARKUP }, base), Object.assign({ city: MARKUP }, base)] });
  env.fn.loadServerSessions();

  for (const row of displayedCells(env.tables["#serverSessions"])) assertCellShows(row[5], MARKUP, "location");
});

test("the sessions table keeps showing an ordinary session as before", () => {
  const session = {
    token: "AU-1234567890abcdef",
    user: "root",
    createdAt: 1700000000000,
    lastUpdate: 1700000001000,
    sourceIp: "192.168.1.20",
    userAgent: "Mozilla/5.0 (X11; Linux x86_64) Chrome/120.0.0.0 Safari/537.36",
    country: "IT",
    city: "Rome",
  };
  const env = newEnvironment({ result: [session] });
  env.fn.loadServerSessions();

  const [row] = displayedCells(env.tables["#serverSessions"]);
  assert.equal(row[0], "root");
  assert.equal(row[3], "192.168.1.20");
  assert.equal(row[5], "Rome, IT");
  assert.match(row[4], /Chrome 120\.0/);
  assert.match(row[6], /AU-123456789/);
});

test("the events table shows the fields of an event as text", () => {
  const env = newEnvironment({
    result: {
      files: [MARKUP],
      events: [{ time: MARKUP, type: MARKUP, component: MARKUP, db: MARKUP, message: MARKUP }],
    },
  });
  env.fn.getServerEvents();

  const config = env.tables["#serverEvents"];
  assert.ok(config, "the events table is built");
  const rows = displayedCells(config);
  assert.equal(rows.length, 1);
  rows[0].forEach((cell, index) => assertCellShows(cell, MARKUP, "events column " + index));
});

test("the filters of the events table list their values as text", () => {
  const env = newEnvironment({
    result: {
      files: [MARKUP, "server-events-2.jsonl"],
      events: [{ time: "1", type: "INFO", component: MARKUP, db: MARKUP, message: "m" }],
    },
  });
  env.fn.getServerEvents();

  for (const selector of ["#serverEventsFile", "#serverEventsComponent", "#serverEventsDb"]) {
    const html = env.html[selector];
    assert.ok(html, selector + " is filled");
    // Nothing but well-formed option elements, whose value and label carry no markup
    assert.match(html, /^(<option value='[^'<>]*'( selected)?>[^<>]*<\/option>)+$/, selector + ": " + html);
  }
});

test("the events table keeps the values of an ordinary event and its filters", () => {
  const env = newEnvironment({
    result: {
      files: ["server-events-1.jsonl"],
      events: [{ time: "2026-01-01 10:00:00", type: "INFO", component: "Server", db: "Sales", message: "Server started" }],
    },
  });
  env.fn.getServerEvents();

  assert.deepEqual(displayedCells(env.tables["#serverEvents"])[0], ["2026-01-01 10:00:00", "INFO", "Server", "Sales", "Server started"]);
  assert.match(env.html["#serverEventsComponent"], /<option value='Server'>Server<\/option>/);
  assert.match(env.html["#serverEventsDb"], /<option value='Sales'>Sales<\/option>/);
});

test("the server settings table shows a setting as text", () => {
  const env = newEnvironment(null, {
    serverData: { settings: [{ key: MARKUP, value: MARKUP, description: MARKUP, default: MARKUP, overridden: false }] },
  });
  env.fn.displayServerSettings();

  const [row] = displayedCells(env.tables["#serverSettings"]);
  assertCellShows(row[0], MARKUP, "key");
  assertCellShows(row[1], MARKUP, "value");
  assertCellShows(row[2], MARKUP, "description");
  assertCellShows(row[3], MARKUP, "default");
  assert.equal(row[4], "false");
  // The value is still the link that edits it
  assert.match(row[1], /^<a href='#' data-on-click="updateServerSetting"/);
});

test("the database settings table shows a setting as text", () => {
  const env = newEnvironment({ result: [{ key: MARKUP, value: MARKUP, description: MARKUP, default: MARKUP, overridden: true }] });
  env.fn.displayDatabaseSettings();

  const [row] = displayedCells(env.tables["#dbSettings"]);
  assertCellShows(row[0], MARKUP, "key");
  assertCellShows(row[1], MARKUP, "value");
  assertCellShows(row[2], MARKUP, "description");
  assertCellShows(row[3], MARKUP, "default");
  assert.equal(row[4], "true");
  assert.match(row[1], /^<a href='#' data-on-click="updateDatabaseSetting"/);
});

test("the settings tables keep showing an ordinary setting as before", () => {
  const setting = { key: "arcadedb.server.name", value: "ArcadeDB_0", description: "Server name", default: "ArcadeDB", overridden: true };
  const env = newEnvironment(null, { serverData: { settings: [setting] } });
  env.fn.displayServerSettings();

  const [row] = displayedCells(env.tables["#serverSettings"]);
  assert.equal(row[0], "arcadedb.server.name");
  assert.match(row[1], /<b>ArcadeDB_0<\/b>/);
  assert.equal(row[2], "Server name");
  assert.equal(row[3], "ArcadeDB");
  assert.equal(row[4], "true");
});
