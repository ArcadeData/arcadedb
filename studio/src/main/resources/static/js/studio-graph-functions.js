function cutSelection() {
  graphOperationInBatch(function () {
    let selected = globalCy.elements(":selected");
    if (selected.length == 0) return;

    removeGraphElement(selected);
    globalCy.layout(globalLayout).run();
  });
}

function cropSelection() {
  graphOperationInBatch(function () {
    let selected = globalCy.nodes().not(globalCy.nodes(":selected"));
    if (selected.length == 0) return;

    removeGraphElement(selected);
    globalCy.makeLayout(globalLayout).run();
  });
}

function searchInGraph() {
  graphOperationInBatch(function () {
    let text = $("#inputGraphSearch").val().trim();
    if (text == "") return;

    let selected = globalCy.nodes(":selected");

    // One pass over the elements: fetching the element list again at every step is quadratic in the graph's size.
    let matched = globalCy.elements().filter(function (el) {
      if (graphFilterIsHidden(el)) return false;

      let data = el.data();

      if (text == data.id) return true;
      if (data.label != null && data.label.indexOf(text) > -1) return true;
      if (data.type != null && data.type.indexOf(text) > -1) return true;

      for (let prop in data.properties) {
        let value = data.properties[prop];
        if (value != null && value.toString().indexOf(text) > -1) return true;
      }
      return false;
    });
    matched.select();

    // what was selected before and did not match; a match that was selected already stays selected
    if (!globalGraphSettings.cumulativeSelection) selected.not(matched).unselect();
  });
}

// ===== Vertex finder =====
//
// Typing in the Graph search box lists the vertices already on the canvas that match (RID, type, label or any
// property value, case-insensitive) without any request. A separate, explicit "Search database" action finds
// vertices that are not loaded yet, either by an exact RID or through a full-text index the user picks - an
// unindexed property is never scanned. Hits of both are merged BY RID, never by label, so two entities that share a
// name stay two choices. Choosing a loaded vertex centres it; choosing a database-only vertex adds just that vertex
// and centres it. searchInGraph() above stays as "select every match".
//
// The row building, the merge and the request assembly are pure functions of plain values (see
// studio/test/graph-vertex-finder.test.js); the handlers below only collect input and paint rows as text.

var GRAPH_FINDER_ROW_LIMIT = 25;
var GRAPH_FINDER_DATABASE_LIMIT = 25;
var GRAPH_FINDER_SNIPPET_MAX = 80;
var GRAPH_FINDER_LABEL_PROPERTIES = ["name", "title", "label"];

/** The matched value as a one-line snippet, shortened around the match when it is long. */
function graphFinderSnippetText(value, lowerNeedle) {
  const text = typeof value === "object" ? JSON.stringify(value) : String(value);
  if (text.length <= GRAPH_FINDER_SNIPPET_MAX) return text;
  const at = Math.max(0, text.toLowerCase().indexOf(lowerNeedle));
  const start = Math.max(0, at - 30);
  const end = Math.min(text.length, start + GRAPH_FINDER_SNIPPET_MAX);
  return (start > 0 ? "…" : "") + text.substring(start, end) + (end < text.length ? "…" : "");
}

/**
 * Where a node matches the text: { field, value } for its RID ("@rid"), type ("@type"), label ("@label") or the first
 * property whose value contains it, or null. The @-metadata keys the serializer puts among the properties are not
 * properties the user could have meant, and null values have no text.
 */
function graphFinderMatchField(data, text) {
  const needle = String(text).toLowerCase();
  if (needle === "") return null;

  if (data.id != null && String(data.id).toLowerCase().indexOf(needle) > -1) return { field: "@rid", value: String(data.id) };
  if (data.type != null && String(data.type).toLowerCase().indexOf(needle) > -1) return { field: "@type", value: String(data.type) };
  if (data.label != null && String(data.label).toLowerCase().indexOf(needle) > -1) return { field: "@label", value: String(data.label) };

  const properties = data.properties || {};
  for (const name in properties) {
    if (name.charAt(0) === "@") continue;
    const value = properties[name];
    if (value == null) continue;
    const valueText = typeof value === "object" ? JSON.stringify(value) : String(value);
    if (valueText.toLowerCase().indexOf(needle) > -1) return { field: name, value: graphFinderSnippetText(value, needle) };
  }
  return null;
}

/** A short human name for a vertex without a configured label: its name, title or label property, if it has one. */
function graphFinderLabel(properties) {
  for (let i = 0; i < GRAPH_FINDER_LABEL_PROPERTIES.length; i++) {
    const value = properties != null ? properties[GRAPH_FINDER_LABEL_PROPERTIES[i]] : null;
    if (typeof value === "string" && value !== "") return value;
  }
  return "";
}

/**
 * Up to three other properties of the vertex as "name: value", so two vertices that share the matched value (two
 * entities both called Kissimmee) can be told apart in the list without opening either.
 */
function graphFinderDetails(properties, matchedField) {
  const details = [];
  const source = properties || {};
  for (const name in source) {
    if (name.charAt(0) === "@" || name === matchedField || source[name] == null) continue;
    details.push(name + ": " + graphFinderSnippetText(source[name], "").substring(0, 40));
    if (details.length === 3) break;
  }
  return details;
}

/** The row of a node that matched: only a property match carries a snippet, the rest is already in the row. */
function graphFinderRow(rid, type, label, properties, match, onCanvas) {
  const matchedField = match != null && match.field.charAt(0) !== "@" ? match.field : null;
  return {
    rid: rid,
    type: type == null ? "" : type,
    label: label || graphFinderLabel(properties),
    snippet: matchedField !== null ? { field: match.field, value: match.value } : null,
    details: graphFinderDetails(properties, matchedField),
    onCanvas: onCanvas,
  };
}

/**
 * The loaded vertices that match, in canvas order, at most `limit` rows plus the total so the list can say how many
 * more there are. `nodes` are the Cytoscape data objects { id, type, label, properties }.
 */
function graphFinderLocalRows(nodes, text, limit) {
  const needle = String(text).trim();
  const rows = [];
  let total = 0;
  if (needle === "") return { rows: rows, total: total };

  for (let i = 0; i < nodes.length; i++) {
    const data = nodes[i];
    const match = graphFinderMatchField(data, needle);
    if (match === null) continue;
    total++;
    if (rows.length < limit) rows.push(graphFinderRow(data.id, data.type, data.label, data.properties, match, true));
  }
  return { rows: rows, total: total };
}

/** The distinct, well-formed RIDs of a full-text answer, in ranking order, at most `limit`. */
function graphFinderDatabaseRids(response, limit) {
  const rids = [];
  const hits = response != null && Array.isArray(response.results) ? response.results : [];
  for (let i = 0; i < hits.length && rids.length < limit; i++) {
    const rid = sqlRid(hits[i] != null ? hits[i].rid : null);
    if (rid !== null && rids.indexOf(rid) < 0) rids.push(rid);
  }
  return rids;
}

/** SELECT FROM [rid, ...] over the well-formed RIDs, or null when there are none. */
function graphFinderFetchCommand(rids) {
  const safe = [];
  for (let i = 0; i < rids.length; i++) {
    const rid = sqlRid(rids[i]);
    if (rid !== null && safe.indexOf(rid) < 0) safe.push(rid);
  }
  return safe.length === 0 ? null : "SELECT FROM [" + safe.join(",") + "]";
}

/**
 * One row per requested RID, in the order requested (the full-text ranking). The server's answer also carries the
 * neighbours of the vertices it returns, so only the requested vertices are kept: a neighbour is not a hit. A RID
 * that did not come back as a vertex (a document, or a record this user may not read) stays as a row that cannot be
 * added, with the reason, instead of disappearing.
 */
function graphFinderDatabaseRows(result, requestedRids, text) {
  const byRid = {};
  const vertices = result != null && Array.isArray(result.vertices) ? result.vertices : [];
  for (let i = 0; i < vertices.length; i++) if (vertices[i] != null && vertices[i].r != null) byRid[vertices[i].r] = vertices[i];

  const rows = [];
  for (let i = 0; i < requestedRids.length; i++) {
    const rid = requestedRids[i];
    const vertex = byRid[rid];
    if (vertex === undefined) {
      rows.push({ rid: rid, type: "", label: "", snippet: null, details: [], onCanvas: false, vertex: null, disabledReason: "Not a vertex, or not readable by this user" });
      continue;
    }
    const match = graphFinderMatchField({ id: vertex.r, type: vertex.t, label: "", properties: vertex.p }, text);
    // A full-text index stems and tokenizes, so the literal text need not be in any value: the details then show what there is
    const row = graphFinderRow(vertex.r, vertex.t, "", vertex.p, match, false);
    row.vertex = vertex;
    row.disabledReason = null;
    rows.push(row);
  }
  return rows;
}

/**
 * The two lists as one, by RID: the loaded rows first (a database hit that is already on the canvas joins them), then
 * the database-only rows. Two vertices with the same label are two rows; the same RID is one.
 */
function graphFinderMergeRows(localRows, databaseRows, isOnCanvas) {
  const seen = {};
  const loaded = [];
  const remote = [];
  for (let i = 0; i < localRows.length; i++) {
    if (seen[localRows[i].rid]) continue;
    seen[localRows[i].rid] = true;
    loaded.push(localRows[i]);
  }
  for (let i = 0; i < databaseRows.length; i++) {
    const row = databaseRows[i];
    if (seen[row.rid]) continue;
    seen[row.rid] = true;
    if (isOnCanvas(row.rid)) loaded.push({ rid: row.rid, type: row.type, label: row.label, snippet: row.snippet, details: row.details, onCanvas: true });
    else remote.push(Object.assign({}, row, { onCanvas: false }));
  }
  return loaded.concat(remote);
}

/**
 * The text as a Lucene query that means exactly what was typed. The full-text endpoint takes Lucene syntax, in which
 * ( ) : - + " [ ] * ? ~ ^ / ! & | \ are operators: a name such as "St. Cloud (FL)" or "AT&T" would otherwise fail to
 * parse or search for something else. A finder box is for names, so every one of them is escaped.
 */
function graphFinderEscapeQuery(text) {
  // The words AND, OR and NOT are operators too, but only in capitals: typed as a name they are lowercased
  return String(text)
    .replace(/\b(AND|OR|NOT)\b/g, function (word) {
      return word.toLowerCase();
    })
    .replace(/[\\+\-!(){}\[\]^"~*?:/&|]/g, "\\$&");
}

/**
 * What the "Search database" action sends: { rids } for an exact record id (no search at all, just a lookup),
 * { request: { path, body } } for the full-text index the user chose, or { error }. Never a scan of unindexed
 * properties: without an index the only database search is the exact RID.
 */
function graphFinderBuildSearch(text, source, bounds) {
  const query = text == null ? "" : String(text).trim();
  if (source === "rid") {
    const rid = sqlRid(query);
    return rid !== null ? { rids: [rid] } : { error: "Type an exact record id such as #12:0 to look it up" };
  }
  if (typeof source === "string" && source.indexOf("index:") === 0) {
    const built = vecBuildRequest("fulltext", { queryText: graphFinderEscapeQuery(query), indexName: source.substring(6), limit: GRAPH_FINDER_DATABASE_LIMIT }, null, bounds);
    return built.error ? { error: built.error } : { request: { path: built.path, body: built.body } };
  }
  return { error: "Choose a full-text index (or an exact record id) to search" };
}

/**
 * Where to put a vertex that has no edges to place it by: the point itself, or the nearest free point on rings around
 * it (eight candidates on the first ring, then more on each), so it neither lands on top of a loaded vertex nor
 * needs an animated layout whose end position is not known when the canvas is centred on it.
 *
 * @param centre    { x, y }, the middle of what the user is looking at
 * @param taken     the { x, y } of every loaded vertex
 * @param clearance the least distance to any of them
 */
function graphFinderFreePosition(centre, taken, clearance) {
  const isFree = function (point) {
    for (let i = 0; i < taken.length; i++) {
      const dx = taken[i].x - point.x;
      const dy = taken[i].y - point.y;
      if (dx * dx + dy * dy < clearance * clearance) return false;
    }
    return true;
  };
  if (isFree(centre)) return { x: centre.x, y: centre.y };

  for (let ring = 1; ring <= 20; ring++) {
    const count = ring * 8;
    for (let step = 0; step < count; step++) {
      const angle = (2 * Math.PI * step) / count;
      const point = { x: centre.x + Math.cos(angle) * ring * clearance, y: centre.y + Math.sin(angle) * ring * clearance };
      if (isFree(point)) return point;
    }
  }
  return { x: centre.x, y: centre.y };
}

/** Why one more vertex cannot be added, or null when there is room (a ceiling of 0 or none means no limit). */
function graphFinderCapacityReason(vertexCount, maxResult) {
  if (!(maxResult > 0) || vertexCount < maxResult) return null;
  return "The canvas is at its limit of " + maxResult + " vertices. Remove some before adding more";
}

// ----- The panel -----

var graphFinder = { seq: 0, cy: null, rows: null, notice: "", controlsOpen: false, indexes: null, indexesDatabase: null };

function graphFinderText() {
  return String($("#inputGraphSearch").val() || "").trim();
}

/** A response is current only while the text, the database and the canvas are the ones it was asked for. */
function graphFinderIsCurrent(token) {
  return token.seq === graphFinder.seq && token.cy === globalCy && token.database === getCurrentDatabase() && token.text === graphFinderText();
}

function graphFinderHide() {
  $("#graphFinderPanel").prop("hidden", true);
  $("#inputGraphSearch").attr("aria-expanded", "false");
}

/** Forgets everything a search produced: the text, the canvas or the database it belonged to has gone. */
function graphFinderReset() {
  graphFinder.seq++;
  graphFinder.cy = null;
  graphFinder.rows = null;
  graphFinder.notice = "";
  graphFinder.controlsOpen = false;
  graphFinder.indexes = null;
  graphFinder.indexesDatabase = null;
  $("#graphFinderControls").prop("hidden", true);
  $("#graphFinderToggle").attr("aria-expanded", "false");
  $("#graphFinderRun").prop("disabled", false);
  graphFinderHide();
}

function graphFinderRowElement(row) {
  const $row = $("<button>", { type: "button", class: "graph-finder-row list-group-item list-group-item-action" });
  const reason = row.disabledReason || (row.onCanvas ? null : graphFinderCapacityReason(Object.keys(globalRenderedVerticesRID).length, globalGraphMaxResult));
  $row.attr("data-on-click", "graphFinderChoose").attr("data-args", JSON.stringify([row.rid]));
  $row.attr("data-rid", row.rid);
  if (reason) $row.prop("disabled", true);

  const $line = $("<span>", { class: "graph-finder-line" });
  if (row.type) $line.append($("<span>", { class: "badge text-bg-secondary graph-finder-type" }).text(row.type));
  if (row.label) $line.append($("<span>", { class: "graph-finder-label" }).text(row.label));
  $line.append($("<span>", { class: "graph-finder-rid text-muted" }).text(row.rid));
  $row.append($line);
  const facts = (row.snippet ? [row.snippet.field + ": " + row.snippet.value] : []).concat(row.details || []);
  if (facts.length > 0) $row.append($("<span>", { class: "graph-finder-snippet text-muted" }).text(facts.join(" · ")));
  if (reason) $row.append($("<span>", { class: "graph-finder-reason text-warning" }).text(reason));
  return $row;
}

function graphFinderHeading(text) {
  return $("<div>", { class: "graph-finder-heading" }).text(text);
}

function graphFinderRender() {
  const text = graphFinderText();
  if (text === "" || globalCy == null) {
    graphFinderHide();
    return;
  }

  const nodes = globalCy.nodes().map(function (n) {
    return n.data();
  });
  const local = graphFinderLocalRows(nodes, text, GRAPH_FINDER_ROW_LIMIT);
  const rows = graphFinderMergeRows(local.rows, graphFinder.rows || [], function (rid) {
    return globalCy.getElementById(rid).nonempty();
  });

  const loaded = rows.filter(function (r) {
    return r.onCanvas;
  });
  const remote = rows.filter(function (r) {
    return !r.onCanvas;
  });

  const $rows = $("#graphFinderRows").empty();
  $rows.append(graphFinderHeading("On canvas" + (loaded.length > 0 ? " (" + loaded.length + ")" : "")));
  if (loaded.length === 0) $rows.append($("<div>", { class: "graph-finder-empty text-muted" }).text("No loaded vertex matches"));
  for (let i = 0; i < loaded.length; i++) $rows.append(graphFinderRowElement(loaded[i]));
  if (local.total > local.rows.length)
    $rows.append($("<div>", { class: "graph-finder-empty text-muted" }).text(local.total - local.rows.length + " more on the canvas. Keep typing to narrow the list"));

  if (remote.length > 0) {
    $rows.append(graphFinderHeading("In the database, not on the canvas (" + remote.length + ")"));
    for (let i = 0; i < remote.length; i++) $rows.append(graphFinderRowElement(remote[i]));
  }

  $("#graphFinderNotice").text(graphFinder.notice);
  graphFinderFillSources();
  $("#graphFinderPanel").prop("hidden", false);
  $("#inputGraphSearch").attr("aria-expanded", "true");
}

function graphFinderSetNotice(message) {
  graphFinder.notice = message;
  $("#graphFinderNotice").text(message);
}

/** Typing: the local list only. Whatever a previous database search found was for other text, so it goes. */
function graphFinderOnInput() {
  graphFinder.seq++;
  graphFinder.rows = null;
  graphFinder.notice = "";
  $("#graphFinderRun").prop("disabled", false);
  graphFinderRender();
}

/** The source choices: the exact RID (only while the text is one) and every full-text index of the database. */
function graphFinderFillSources() {
  const $source = $("#graphFinderSource");
  const current = $source.val();
  const isRid = sqlRid(graphFinderText()) !== null;
  const indexes = graphFinder.indexes || [];

  $source.empty();
  $source.append($("<option>", { value: "rid" }).prop("disabled", !isRid).text("Exact record id"));
  for (let i = 0; i < indexes.length; i++) $source.append($("<option>", { value: "index:" + indexes[i].name }).text(indexes[i].name));

  let chosen = current;
  if (!chosen || $source.find("option").filter(function () { return this.value === chosen && !this.disabled; }).length === 0)
    chosen = isRid ? "rid" : indexes.length > 0 ? "index:" + indexes[0].name : "rid";
  $source.val(chosen);

  if (graphFinder.controlsOpen && graphFinder.indexes !== null && indexes.length === 0 && graphFinder.notice === "")
    $("#graphFinderNotice").text("This database has no full-text index. Only an exact record id (such as #12:0) can be looked up.");
}

/** Opens or closes the database controls. The indexes are discovered here, when they are first wanted, never while typing. */
function graphFinderToggleDatabase() {
  graphFinder.controlsOpen = !graphFinder.controlsOpen;
  $("#graphFinderControls").prop("hidden", !graphFinder.controlsOpen);
  $("#graphFinderToggle").attr("aria-expanded", graphFinder.controlsOpen ? "true" : "false");
  if (!graphFinder.controlsOpen) return;

  const database = getCurrentDatabase();
  if (graphFinder.indexes !== null && graphFinder.indexesDatabase === database) {
    graphFinderFillSources();
    return;
  }
  fetchSchemaTypes(function (types) {
    if (database !== getCurrentDatabase()) return;
    graphFinder.indexes = vecSearchableIndexes(types || []).fulltext;
    graphFinder.indexesDatabase = database;
    graphFinderFillSources();
  });
}

/** An error text the notice line can hold: the parser's own messages repeat themselves across several lines. */
function graphFinderShorten(message) {
  const text = String(message).replace(/\s+/g, " ").trim();
  return text.length > 160 ? text.substring(0, 160) + "…" : text;
}

function graphFinderErrorMessage(jqXHR) {
  try {
    const json = JSON.parse(jqXHR.responseText);
    return graphFinderShorten(json.detail || json.error || "Search failed");
  } catch (e) {
    return graphFinderShorten(jqXHR.responseText || "Search failed");
  }
}

/**
 * The explicit database search. Two steps for a full-text index (the hits, then the vertices behind them) and one for
 * an exact RID. Nothing reaches the canvas from here: the rows only appear in the list, and a failure or a stale
 * answer leaves everything as it was.
 */
function graphFinderSearchDatabase() {
  const database = getCurrentDatabase();
  if (!database || globalCy == null) return;

  const text = graphFinderText();
  const plan = graphFinderBuildSearch(text, $("#graphFinderSource").val(), typeof vecBounds !== "undefined" ? vecBounds : null);
  if (plan.error) {
    graphFinderSetNotice(plan.error);
    return;
  }

  const token = { seq: ++graphFinder.seq, cy: globalCy, database: database, text: text };
  graphFinder.cy = globalCy;
  graphFinderSetNotice("Searching the database...");
  $("#graphFinderRun").prop("disabled", true);

  const finish = function (rows, notice) {
    $("#graphFinderRun").prop("disabled", false);
    if (rows !== null) graphFinder.rows = rows;
    graphFinder.notice = notice;
    graphFinderRender();
  };
  const fail = function (jqXHR) {
    if (!graphFinderIsCurrent(token)) return;
    finish(null, graphFinderErrorMessage(jqXHR));
  };

  const fetchRows = function (rids) {
    const command = graphFinderFetchCommand(rids);
    if (command === null) {
      finish([], "No database match");
      return;
    }
    jQuery
      .ajax({
        type: "POST",
        url: "api/v1/query/" + encodeDatabaseName(database),
        data: JSON.stringify({ language: "sql", command: command, serializer: "studio" }),
        beforeSend: function (xhr) {
          xhr.setRequestHeader("Authorization", globalCredentials);
        },
      })
      .done(function (data) {
        if (!graphFinderIsCurrent(token)) return;
        const rows = graphFinderDatabaseRows(data.result, rids, text);
        const usable = rows.filter(function (r) {
          return r.vertex != null;
        }).length;
        finish(rows, usable + " of " + rows.length + " database " + (rows.length === 1 ? "match is a vertex" : "matches are vertices"));
      })
      .fail(fail);
  };

  if (plan.rids) {
    fetchRows(plan.rids);
    return;
  }
  jQuery
    .ajax({
      type: "POST",
      url: "api/v1/vector/" + encodeDatabaseName(database) + "/" + plan.request.path,
      data: JSON.stringify(plan.request.body),
      contentType: "application/json",
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      if (!graphFinderIsCurrent(token)) return;
      const rids = graphFinderDatabaseRids(data, GRAPH_FINDER_DATABASE_LIMIT);
      if (rids.length === 0) finish([], "No database match");
      else fetchRows(rids);
    })
    .fail(fail);
}

/** Centres the canvas on a node without changing the zoom, and marks it for a moment so it is found. */
function graphFinderCentre(node) {
  if (globalCy == null || node.empty()) return;
  globalCy.animate({ center: { eles: node }, duration: 250 });
  node.addClass("finder-hit");
  setTimeout(function () {
    if (!node.removed()) node.removeClass("finder-hit");
  }, 2500);
}

/** A row was chosen: centre the vertex if it is loaded, otherwise add just that vertex first. */
function graphFinderChoose(rid) {
  const safe = sqlRid(rid);
  if (safe === null || globalCy == null) return;

  const loaded = globalCy.getElementById(safe);
  if (loaded.nonempty()) {
    graphFinderCentre(loaded);
    graphFinderRender();
    return;
  }

  let vertex = null;
  if (graphFinder.rows !== null && graphFinder.cy === globalCy)
    for (let i = 0; i < graphFinder.rows.length; i++) if (graphFinder.rows[i].rid === safe) vertex = graphFinder.rows[i].vertex;
  if (vertex == null) {
    graphFinderSetNotice("That vertex is no longer available to add. Search the database again");
    return;
  }

  const reason = graphFinderCapacityReason(Object.keys(globalRenderedVerticesRID).length, globalGraphMaxResult);
  if (reason !== null) {
    graphFinderSetNotice(reason);
    graphFinderRender();
    return;
  }

  // The vertex goes where the user is looking, clear of the vertices already there, and the canvas is then centred on it
  const extent = globalCy.extent();
  const taken = globalCy.nodes().map(function (n) {
    return n.position();
  });
  const position = graphFinderFreePosition(
    { x: (extent.x1 + extent.x2) / 2, y: (extent.y1 + extent.y2) / 2 },
    taken,
    (globalGraphSettings.nodeSize || 25) * 3
  );
  appendToGraph({ vertices: [vertex], edges: [], records: [] }, { position: position });
  graphFinderCentre(globalCy.getElementById(safe));
  graphFinderSetNotice("");
  graphFinderRender();
}

/** Arrow keys walk the rows, Escape closes the panel and returns to the text. */
function graphFinderOnKeydown(event) {
  if (event.key === "Escape") {
    if ($("#graphFinderPanel").prop("hidden")) return;
    graphFinderHide();
    $("#inputGraphSearch").trigger("focus");
    return;
  }
  if (event.key !== "ArrowDown" && event.key !== "ArrowUp") return;

  const rows = $("#graphFinderRows .graph-finder-row:not(:disabled)").toArray();
  if (rows.length === 0 || $("#graphFinderPanel").prop("hidden")) return;
  const at = rows.indexOf(document.activeElement);
  let next;
  if (event.key === "ArrowDown") next = at < 0 ? 0 : Math.min(rows.length - 1, at + 1);
  else next = at <= 0 ? -1 : at - 1;

  event.preventDefault();
  if (next < 0) $("#inputGraphSearch").trigger("focus");
  else rows[next].focus();
}

$(document).on("input", "#inputGraphSearch", graphFinderOnInput);
$(document).on("focusin", "#inputGraphSearch", function () {
  if (graphFinderText() !== "") graphFinderRender();
});
$(document).on("keydown", "#inputGraphSearch, #graphFinderPanel", graphFinderOnKeydown);
$(document).on("mousedown", function (event) {
  if ($(event.target).closest("#graphFinderPanel, #inputGraphSearch").length === 0) graphFinderHide();
});

function selectGraphElementByType(type) {
  graphOperationInBatch(function () {
    let selected = globalCy.nodes(":selected");

    // compared on the data, not written into a selector: a type name can hold a quote, a bracket or a space
    let ofType = globalCy.elements().filter(function (ele) {
      return ele.data("type") === type;
    });
    ofType.select();

    // the elements that were selected and are not of the type; those that are of the type stay selected
    if (!globalGraphSettings.cumulativeSelection) selected.not(ofType).unselect();
  });
}

function selectOrphanVertices() {
  graphOperationInBatch(function () {
    if (!globalGraphSettings.cumulativeSelection) globalCy.nodes(":selected").unselect();

    globalCy
      .nodes()
      .filter(function (ele) {
        return ele.outgoers().length == 0 && ele.incomers().length == 0;
      })
      .select();
  });
}

function invertVertexSelection() {
  graphOperationInBatch(function () {
    let selected = globalCy.nodes(":selected");
    let notSelected = globalCy.nodes().not(":selected");
    selected.unselect();
    notSelected.select();
  });
}

function selectNeighbors(depth) {
  graphOperationInBatch(function () {
    if (depth < 1) depth = 1;

    let selected = globalCy.nodes(":selected");

    let out = selected.outgoers();
    let inc = selected.incomers();

    for (let i = 1; i < depth; ++i) {
      out = out.outgoers();
      inc = inc.incomers();
    }
    out.select();
    inc.select();

    // the neighbours that were selected already stay selected
    if (!globalGraphSettings.cumulativeSelection) selected.not(out).not(inc).unselect();
  });
}

function shortestPath() {
  graphOperationInBatch(function () {
    let selected = globalCy.nodes(":selected");
    if (selected.length != 2) {
      globalAlert("Select 2 nodes");
      return;
    }
    var dijkstra = globalCy.elements().dijkstra(selected[0]);
    var pathToJ = dijkstra.pathTo(selected[1]);

    pathToJ.select();
  });
}

function graphOperationInBatch(callback) {
  globalCy.startBatch();
  globalEnableElementPanel = false;
  try {
    callback();
  } finally {
    globalEnableElementPanel = true;
    globalCy.endBatch();
    displaySelectedNode();
  }
}
