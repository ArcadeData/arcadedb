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
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */

// Issue #11334: the group editor rebuilds the "access" list of a group from its checkboxes, so a database permission with no
// checkbox is silently dropped from a group the next time it is saved. The names come from the engine, the authority on them.
//
//     node --test studio/test/security-database-permissions.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const STATIC = path.join(__dirname, "..", "src", "main", "resources", "static");
const js = fs.readFileSync(path.join(STATIC, "js", "studio-security.js"), "utf8");
const html = fs.readFileSync(path.join(STATIC, "security.html"), "utf8");
const engine = fs.readFileSync(
  path.join(__dirname, "..", "..", "engine", "src", "main", "java", "com", "arcadedb", "security", "SecurityDatabaseUser.java"),
  "utf8"
);

const enumBody = engine.substring(engine.indexOf("enum DATABASE_ACCESS"), engine.indexOf("DATABASE_ACCESS(final String"));
const permissions = [...enumBody.matchAll(/^\s+[A-Z_]+\("(\w+)"/gm)].map((m) => m[1]);

test("the scan still reaches the permissions of the engine", () => {
  assert.ok(permissions.includes("updateSecurity"));
  assert.ok(permissions.includes("backupDatabase"));
});

for (const permission of permissions)
  test("the group editor loads, clears and saves " + permission, () => {
    const saved = js.match(new RegExp('\\$\\("#(groupPerm\\w+)"\\)\\.is\\(":checked"\\)\\) dbPerms\\.push\\("' + permission + '"\\)'));
    assert.ok(saved, "saved");
    assert.ok(html.includes('id="' + saved[1] + '"'), "has a checkbox");
    assert.ok(js.includes('$("#' + saved[1] + '").prop("checked", access.indexOf("' + permission + '") >= 0)'), "loaded");
    assert.ok(js.includes('$("#' + saved[1] + '").prop("checked", false)'), "cleared");
  });

test("an API token can be given the backup permission", () => {
  assert.ok(html.includes('id="tokenPermBackup"'));
  assert.ok(js.includes('if ($("#tokenPermBackup").is(":checked")) dbPerms.push("backupDatabase");'));
});
