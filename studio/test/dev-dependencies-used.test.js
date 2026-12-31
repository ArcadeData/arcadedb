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

// Regression test for issue #12502: `npm audit --audit-level=moderate` failed the "Frontend Security Audit" job on every
// pull request that touched Studio, whatever it changed. The advisories (domutils, css-what and what depends on them) all
// came in through html-webpack-plugin -> pretty-error -> renderkid, and html-webpack-plugin was a devDependency that
// webpack.config.js never loaded: the build does not generate an HTML page, it copies vendor files (studio/CLAUDE.md). The
// plugin, pretty-error and renderkid were already at their latest release, so no update could clear the audit. file-loader
// and url-loader were in the same position (the rules use webpack's own asset modules), only without an advisory yet.
//
// A build tool nothing runs still puts its whole dependency tree in package-lock.json, where the audit reads it, so this
// pins that every devDependency is one the build reaches:
//  - webpack.config.js requires it (a plugin), or
//  - a rule of the loaded configuration names it (a loader), or
//  - an npm script runs one of its executables, or
//  - a package reached in one of those ways names it as a peer (webpack runs webpack-cli that way).
//
// The audit itself needs the registry and stays in .github/workflows/studio-security-audit.yml.
//
// @author lvca (l.garulli@arcadedata.com)
//
// Run with:
//
//     node --test studio/test/dev-dependencies-used.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const STUDIO = path.join(__dirname, "..");
const PKG = JSON.parse(fs.readFileSync(path.join(STUDIO, "package.json"), "utf8"));
const CONFIG_FILE = path.join(STUDIO, "webpack.config.js");

/** The package a module specifier or a loader request belongs to: `@scope/name/file` -> `@scope/name`, `name/file?x` -> `name`. */
function packageOf(request) {
  const parts = request.split("?")[0].split("/");
  return request.startsWith("@") ? parts.slice(0, 2).join("/") : parts[0];
}

/** The packages a source loads through `require()`, comments left out. */
function requiredPackages(code) {
  const stripped = code.replace(/\/\*[\s\S]*?\*\//g, "").replace(/^\s*\/\/.*$/gm, "");
  const found = [];
  for (const m of stripped.matchAll(/\brequire\s*\(\s*["']([^"']+)["']\s*\)/g)) if (!m[1].startsWith(".")) found.push(packageOf(m[1]));
  return found;
}

/** The packages the rules of a webpack configuration name as loaders, through `loader`, `use`, `oneOf` and `rules`. */
function loaderPackages(rules) {
  const found = [];
  const add = (use) => {
    if (typeof use === "string") found.push(packageOf(use));
    else if (Array.isArray(use)) use.forEach(add);
    else if (use && typeof use.loader === "string") found.push(packageOf(use.loader));
  };
  for (const rule of rules || []) {
    add(rule.loader);
    add(rule.use);
    found.push(...loaderPackages(rule.oneOf), ...loaderPackages(rule.rules));
  }
  return found;
}

/** The first word of every command an npm script chains: `a --x && b | c` -> a, b, c. */
function scriptCommands(scripts) {
  const found = [];
  for (const script of Object.values(scripts || {}))
    for (const command of script.split(/&&|\|\||[;|]/)) {
      const word = command.trim().split(/\s+/)[0];
      if (word) found.push(word);
    }
  return found;
}

/** The executables a package manifest declares. */
function binaries(manifest) {
  if (typeof manifest.bin === "string") return [manifest.name];
  return Object.keys(manifest.bin || {});
}

/**
 * The devDependencies nothing reaches. `direct` holds the packages the configuration requires or names as loaders,
 * `commands` the words the npm scripts run, `manifestOf` returns the package.json of an installed package.
 */
function unused(devDependencies, direct, commands, manifestOf) {
  const used = new Set();
  for (const name of devDependencies)
    if (direct.includes(name) || binaries(manifestOf(name)).some((bin) => commands.includes(bin))) used.add(name);
  for (let grown = true; grown; ) {
    grown = false;
    for (const name of [...used]) {
      const manifest = manifestOf(name);
      for (const peer of Object.keys(Object.assign({}, manifest.peerDependencies, manifest.peerDependenciesMeta)))
        if (devDependencies.includes(peer) && !used.has(peer)) {
          used.add(peer);
          grown = true;
        }
    }
  }
  return devDependencies.filter((name) => !used.has(name));
}

const installed = (name) => JSON.parse(fs.readFileSync(path.join(STUDIO, "node_modules", name, "package.json"), "utf8"));
const devDependencies = Object.keys(PKG.devDependencies || {});
const required = requiredPackages(fs.readFileSync(CONFIG_FILE, "utf8"));
const loaders = loaderPackages(require(CONFIG_FILE).module.rules);
const commands = scriptCommands(PKG.scripts);

test("the scan still reaches package.json's devDependencies, webpack.config.js and the npm scripts", () => {
  assert.ok(devDependencies.length > 0, "package.json declares devDependencies");
  assert.ok(
    required.some((name) => devDependencies.includes(name)),
    "webpack.config.js requires a devDependency: " + required.join(", ")
  );
  assert.ok(
    loaders.some((name) => devDependencies.includes(name)),
    "a rule of webpack.config.js names a devDependency as a loader: " + loaders.join(", ")
  );
  assert.ok(
    devDependencies.some((name) => binaries(installed(name)).some((bin) => commands.includes(bin))),
    "an npm script of package.json runs the executable of a devDependency: " + commands.join(", ")
  );
});

test("every devDependency is a tool the build runs", () => {
  assert.deepEqual(
    unused(devDependencies, required.concat(loaders), commands, installed),
    [],
    "devDependencies that webpack.config.js does not require, no rule names as a loader, no npm script runs and no such package " +
      "names as a peer. Nothing runs them, and their dependency trees are still in package-lock.json for npm audit to fail on"
  );
});

test("the check refuses a plugin the configuration does not load, and follows a peer", () => {
  const manifests = {
    webpack: { name: "webpack", bin: { webpack: "bin/webpack.js" }, peerDependenciesMeta: { "webpack-cli": { optional: true } } },
    "webpack-cli": { name: "webpack-cli", bin: { "webpack-cli": "bin/cli.js" } },
    "copy-webpack-plugin": { name: "copy-webpack-plugin" },
    "css-loader": { name: "css-loader" },
    "html-webpack-plugin": { name: "html-webpack-plugin", peerDependencies: { webpack: "^5.20.0" } },
    "url-loader": { name: "url-loader", peerDependencies: { "file-loader": "*", webpack: "^5.0.0" } },
    "file-loader": { name: "file-loader" },
    lone: { name: "lone", bin: "cli.js" },
  };
  const code = "// const Html = require('html-webpack-plugin');\nconst path = require('path');\nconst Copy = require('copy-webpack-plugin');\n" +
    "const local = require('./local');\n";
  assert.deepEqual(requiredPackages(code), ["path", "copy-webpack-plugin"]);
  const rules = [{ test: /\.css$/, use: ["style-loader", { loader: "css-loader?modules" }] }, { oneOf: [{ loader: "@scope/a-loader/dist/x.js" }] }];
  assert.deepEqual(loaderPackages(rules), ["style-loader", "css-loader", "@scope/a-loader"]);
  assert.deepEqual(scriptCommands({ build: "webpack --mode=production", pre: "npm run a && lone | tee x; echo done" }), ["webpack", "npm", "lone", "tee", "echo"]);
  assert.deepEqual(
    unused(Object.keys(manifests), ["path", "copy-webpack-plugin", "style-loader", "css-loader"], ["webpack", "npm", "lone"], (name) => manifests[name]),
    ["html-webpack-plugin", "url-loader", "file-loader"]
  );
});
