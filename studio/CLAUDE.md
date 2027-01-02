# Studio CLAUDE.md

This file provides guidance to Claude Code when working with the ArcadeDB Studio frontend.

## Overview

ArcadeDB Studio is the web-based administration interface for ArcadeDB. It is a **traditional multi-page SPA** (not React/Vue/Angular) built with jQuery 4.0 + Bootstrap 5.3. All JavaScript modules use global functions and variables attached to the window scope. There is no module bundler for application code - only vendor libraries are processed by Webpack.

The dependency set and versions are in `package.json`. The framework constraint (jQuery + Bootstrap 5 only, third-party libraries Apache 2.0 compatible) is in the root `CLAUDE.md`.

## Build System

### npm + Webpack (vendor bundling only)

Webpack is used **solely** to copy vendor libraries from `node_modules/` into `src/main/resources/static/dist/`. It does NOT bundle, transpile, or process the Studio application JS files. The application JS files are loaded directly via `<script>` tags in `index.html`.

### Maven Integration

**Full build from project root**: `mvn clean install` (includes Studio build)
**Studio-only build**: `cd studio && npm run build`

### Build Output

Webpack writes vendor JS/CSS/fonts to `src/main/resources/static/dist/`. That folder is committed to git and deployed inside the JAR.

## Non-obvious file notes

The tree under `src/main/resources/static/` is self-explanatory from `ls`. Two things it does not tell you:

- `.npmrc` sets `legacy-peer-deps=true`, required for jQuery 4.0 compatibility. Do not remove it.
- `src/main/js/vendor-libs.js` is the Webpack entry point only. It is not application code.

## Application Architecture

### HTML Template System

`index.html` is the main entry point. It uses a server-side include directive `${include:filename.html}` to compose tabs at serve time. Each tab is a separate HTML file that gets inlined into the main page.

**Tab structure**: Left vertical sidebar nav (`col-1`) + Right content pane (`col-11`)

Tabs: Query | Database | Server | Cluster | API | Info | Logout

### JavaScript Module Loading Order

All modules are loaded via `<script>` tags in `index.html` (no ES modules, no imports). **Order matters**:

1. Vendor libraries (jQuery, Bootstrap, SweetAlert2, CodeMirror, DataTables, Cytoscape, Apache ECharts + `studio-charts.js`)
2. Compatibility shims (Bootstrap 4 -> 5 data attribute mapping, Toast init)
3. `studio-utils.js` - Must load first (other modules depend on its globals)
4. `studio-database.js` - Database operations
5. `studio-server.js` - Server monitoring
6. `studio-cluster.js` - Cluster management
7. `studio-table.js` - Table rendering
8. `studio-graph.js` - Graph setup (owns the graph settings model and the live physics defaults)
9. `studio-graph-widget.js` - Graph interactions
10. `studio-graph-physics.js` - Live physics of the graph view (d3-force simulation)
11. `studio-graph-filter.js` - Graph Filters panel: hide/show vertex and edge types and elements by property without leaving the graph
12. `studio-graph-functions.js` - Graph utilities
13. `studio-split-view.js` - Split view of the query result: Table and Graph side by side, linked through the record id

## Server API Integration

The endpoint set is registered in `server/src/main/java/com/arcadedb/server/http/HttpServer.java` and served by the handlers in `com.arcadedb.server.http.handler`.

## Key Coding Patterns

### Notifications
```javascript
globalNotify("Title", "message", "success");   // Toast notification (top-right)
globalNotify("Title", "message", "danger");     // Error toast
globalAlert("Title", "HTML content", "error");  // Modal alert (SweetAlert2)
globalConfirm("Title", "text", "warning", yesCallback, noCallback);  // Confirm dialog
```

### HTML Escaping
Always use `escapeHtml(value)` when rendering user data into the DOM to prevent XSS.

### localStorage Helpers
```javascript
globalStorageSave("key", value);
globalStorageLoad("key", defaultValue);
```

### Bootstrap Compatibility
The app includes a shim that maps Bootstrap 4 `data-toggle` / `data-dismiss` attributes to Bootstrap 5 `data-bs-toggle` / `data-bs-dismiss`. New code should use the `data-bs-*` prefix directly.

## Testing

Frontend unit tests live in `studio/test/*.test.js` and run on Node's built-in test runner (`node:test` + `node:assert`) - no Jest/Mocha dependency. Run them with `npm test` from `studio/`, or through Maven: the `test` phase of the `arcadedb-studio` module runs `npm test` (skipped by `-DskipTests`).

Because there is no bundler for application JS, the tests read the relevant `studio-*.js` file, extract the functions under test with a brace matcher and `eval` them. Keep the logic worth testing in **pure functions** that take plain values instead of reading the DOM (e.g. `buildCreateIndexCommand()` / `validateCreateIndexOptions()`); the jQuery handler then only collects inputs and delegates.

Backend integration with the Studio is tested through the server module's Java test suite (HTTP endpoint tests), and end-to-end through the `e2e-studio` module.

## Development Workflow

### Making Changes to Studio JS

1. Edit files directly in `src/main/resources/static/js/`
2. No build step needed for application JS changes
3. Reload the browser to see changes
4. If modifying vendor dependencies: run `npm run build` to update `dist/`

### Adding a New Vendor Library

1. `npm install <package>` in the `studio/` directory
2. Add copy patterns to `webpack.config.js` for the needed files
3. Add `<script>` or `<link>` tags to `index.html`
4. Run `npm run build`
5. Verify license compatibility (Apache 2.0 or allowed list)

### Adding a New Tab/Page

1. Create a new HTML file (e.g., `newtab.html`) with a `<div class="tab-pane">` wrapper
2. Add the `${include:newtab.html}` directive to `index.html`
3. Add a nav item `<li>` in the sidebar
4. Create a corresponding `studio-newtab.js` file
5. Add the `<script>` tag to `index.html` (after dependencies)

## Important Conventions

- **No ES modules**: Everything is global functions. No `import`/`export`.
- **No TypeScript**: Plain JavaScript only.
- **No transpilation**: Code runs directly in the browser as-is.
- **No linting**: No ESLint/Prettier configured.
- **Function naming**: camelCase, often prefixed by module area (e.g., `updateServer()`, `renderGraph()`)
- **jQuery 4.0**: Some jQuery 3.x patterns may not work. `.on()` preferred over deprecated shortcuts.
- **Bootstrap 5**: Use `data-bs-*` attributes, not `data-*` (Bootstrap 4 style).
- **Security**: Always escape user input with `escapeHtml()` before rendering to DOM.
- **No inline script**: the server sends Studio with a Content-Security-Policy whose `script-src` refuses inline code
  (issue #9681), so an `onclick="..."` (any `on*=` attribute), a `javascript:` URL or an inline `<script>` block silently
  does nothing. Page scripts live in `js/`. Bind a handler with `data-on-click="fn"` (also `data-on-change`,
  `data-on-input`, `data-on-keydown`, `data-on-enter`) plus `data-args='[...]'` in static HTML, or with
  `studioAction("fn", [args])` in HTML built in JavaScript, and add `fn` to `STUDIO_ACTIONS` in `js/studio-actions.js`.
  `test/content-security-policy.test.js` fails on anything left inline.
- **No System.out equivalent**: Don't leave `console.log()` debug statements in production code.
