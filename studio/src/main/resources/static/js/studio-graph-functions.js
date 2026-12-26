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

  graphFinderEnsureIndexes(graphFinderFillSources);
}

/** The full-text indexes of the current database, discovered once per database and only when first wanted. */
function graphFinderEnsureIndexes(callback) {
  const database = getCurrentDatabase();
  if (graphFinder.indexes !== null && graphFinder.indexesDatabase === database) {
    callback(graphFinder.indexes);
    return;
  }
  fetchSchemaTypes(function (types) {
    if (database !== getCurrentDatabase()) return;
    graphFinder.indexes = vecSearchableIndexes(types || []).fulltext;
    graphFinder.indexesDatabase = database;
    callback(graphFinder.indexes);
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
 * Looks vertices up in the database: by an exact RID, or through the full-text index `source` names (two steps: the hits,
 * then the vertices behind them). Calls done(rows, notice) or fail(message), and neither once isCurrent() is false.
 * Nothing here touches the canvas.
 */
function graphFinderQueryDatabase(text, source, isCurrent, done, fail) {
  const database = getCurrentDatabase();
  const plan = graphFinderBuildSearch(text, source, typeof vecBounds !== "undefined" ? vecBounds : null);
  if (plan.error) {
    fail(plan.error);
    return;
  }

  const onFail = function (jqXHR) {
    if (!isCurrent()) return;
    fail(graphFinderErrorMessage(jqXHR));
  };

  const fetchRows = function (rids) {
    const command = graphFinderFetchCommand(rids);
    if (command === null) {
      done([], "No database match");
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
        if (!isCurrent()) return;
        const rows = graphFinderDatabaseRows(data.result, rids, text);
        const usable = rows.filter(function (r) {
          return r.vertex != null;
        }).length;
        done(rows, usable + " of " + rows.length + " database " + (rows.length === 1 ? "match is a vertex" : "matches are vertices"));
      })
      .fail(onFail);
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
      if (!isCurrent()) return;
      const rids = graphFinderDatabaseRids(data, GRAPH_FINDER_DATABASE_LIMIT);
      if (rids.length === 0) done([], "No database match");
      else fetchRows(rids);
    })
    .fail(onFail);
}

/**
 * The explicit database search of the Graph search box. A failure or a stale answer leaves everything as it was, and
 * the rows only appear in the list.
 */
function graphFinderSearchDatabase() {
  if (!getCurrentDatabase() || globalCy == null) return;

  const text = graphFinderText();
  const token = { seq: ++graphFinder.seq, cy: globalCy, database: getCurrentDatabase(), text: text };
  graphFinder.cy = globalCy;
  graphFinderSetNotice("Searching the database...");
  $("#graphFinderRun").prop("disabled", true);

  graphFinderQueryDatabase(
    text,
    $("#graphFinderSource").val(),
    function () {
      return graphFinderIsCurrent(token);
    },
    function (rows, notice) {
      $("#graphFinderRun").prop("disabled", false);
      graphFinder.rows = rows;
      graphFinder.notice = notice;
      graphFinderRender();
    },
    function (message) {
      $("#graphFinderRun").prop("disabled", false);
      graphFinder.notice = message;
      graphFinderRender();
    }
  );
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

/** Arrow keys walk the rows, Enter in the box takes the first one, Escape closes the panel and returns to the text. */
function graphFinderOnKeydown(event) {
  if (event.key === "Enter" && event.target.id === "inputGraphSearch") {
    const first = $("#graphFinderRows .graph-finder-row:not(:disabled)").first();
    event.preventDefault();
    if (first.length > 0 && !$("#graphFinderPanel").prop("hidden")) {
      first.trigger("click");
      graphFinderHide();
    } else searchInGraph();
    return;
  }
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

// ===== Shortest path =====
//
// Select > Shortest Path opens a dialog for the two selected vertices with two ways to answer:
//  - On canvas: the shortest route among the vertices and edges already loaded, selected, as it always was. When there
//    is none it says so ("No path on canvas"): that is not an answer about the database.
//  - Search database: ONE shortest route in the database, with a direction, optional relationship types and a hop limit,
//    previewed as an ordered list of vertices and directed edges. Each is marked "on canvas" or "will be added". Only
//    "Add path" changes the canvas: it adds the missing pieces and highlights the whole route. Cancelling, a failed or
//    stale search, or a route that does not fit within the graph limit leaves the graph exactly as it was.
//
// "No path within these constraints" (the search worked and found nothing) and a failed search are told apart.
//
// The request, the verification of the route that comes back and the preview are pure functions of plain values (see
// studio/test/graph-path-preview.test.js); commitPathPreview() in studio-graph-widget.js does the adding.

var GRAPH_PATH_MAX_HOPS = 10;
var GRAPH_PATH_DEFAULT_HOPS = 3;
var GRAPH_PATH_DIRECTIONS = ["BOTH", "OUT", "IN"];
var GRAPH_PATH_TIMEOUT_MS = 120000;

/**
 * The options of shortestPath() from the dialog's raw values: { options } or { error }. The direction is one of the
 * engine's three, the hop limit a whole number from 1 to 10, and the relationship types a trimmed, de-duplicated list
 * that is sent only when something was typed.
 */
function graphPathBuildOptions(form) {
  const direction = form != null ? form.direction : null;
  if (GRAPH_PATH_DIRECTIONS.indexOf(direction) < 0) return { error: "Choose a direction: either, outgoing or incoming" };

  const rawHops = String(form.maxHops == null ? "" : form.maxHops).trim();
  const hops = /^\d+$/.test(rawHops) ? Number(rawHops) : NaN;
  if (!(hops >= 1 && hops <= GRAPH_PATH_MAX_HOPS)) return { error: "Max hops must be a whole number from 1 to " + GRAPH_PATH_MAX_HOPS };

  const options = { direction: direction, maxDepth: hops };
  const names = [];
  const typed = String(form.edgeTypes == null ? "" : form.edgeTypes).split(",");
  for (let i = 0; i < typed.length; i++) {
    const name = typed[i].trim();
    if (name !== "" && names.indexOf(name) < 0) names.push(name);
  }
  if (names.length > 0) options.edgeTypeNames = names;
  return { options: options };
}

/**
 * The command that asks for the route, { command, params }, or null when an endpoint is not a RID or both are the same
 * vertex. The RIDs are validated; every option travels as a parameter, so a relationship type name containing a quote
 * is just a name. `edge: true` makes the route list its edges between its vertices.
 */
function graphPathCommand(source, target, options) {
  const from = sqlRid(source);
  const to = sqlRid(target);
  if (from === null || to === null || from === to) return null;
  return {
    command: "SELECT shortestPath(" + from + ", " + to + ", :opts) AS path",
    params: { opts: Object.assign({}, options, { edge: true }) },
  };
}

/** The RIDs of the route that the answer did not carry the vertex or edge for, in route order. */
function graphPathUnresolved(path, vertices, edges) {
  const known = {};
  for (let i = 0; i < (vertices || []).length; i++) if (vertices[i] != null) known[vertices[i].r] = true;
  for (let i = 0; i < (edges || []).length; i++) if (edges[i] != null) known[edges[i].r] = true;

  const missing = [];
  for (let i = 0; Array.isArray(path) && i < path.length; i++) {
    const rid = sqlRid(path[i]);
    if (rid !== null && !known[rid] && missing.indexOf(rid) < 0) missing.push(rid);
  }
  return missing;
}

/**
 * Verifies the route the database answered and turns it into ordered steps: { steps, hops, source, target }, or
 * { error }. With `edge: true` the answer is vertex, edge, vertex, ...; what is trusted are the EDGES, in order, and
 * their real endpoints, not the vertex ids interleaved among them: the walk starts at the source, takes each edge to its other end (only in the requested
 * direction when it is OUT or IN) and must arrive at the target. A route that is incomplete (anything not hydrated),
 * longer than the limit, that revisits a vertex or that does not follow real edges is refused rather than shown.
 *
 * @param vertices the hydrated vertices of the answer ({ r, t, p, ... })
 * @param edges    the hydrated edges ({ r, t, o: out vertex, i: in vertex, p })
 */
function graphPathWalk(path, vertices, edges, source, target, options) {
  if (!Array.isArray(path) || path.length === 0) return { error: "The database did not return a route" };
  if (path[0] !== source) return { error: "The route does not start at the selected vertex" };
  if (path[path.length - 1] !== target) return { error: "The route does not end at the selected vertex" };

  const vertexByRid = {};
  for (let i = 0; i < (vertices || []).length; i++) if (vertices[i] != null) vertexByRid[vertices[i].r] = vertices[i];
  const edgeByRid = {};
  for (let i = 0; i < (edges || []).length; i++) if (edges[i] != null) edgeByRid[edges[i].r] = edges[i];

  // The answer alternates vertex, edge, vertex, ...: what is trusted are the EDGES (the odd positions), in order, and the
  // endpoints they really have. The vertex ids between them are not relied on: the walk below finds the vertices.
  if (path.length % 2 === 0) return { error: "The route is not complete: it does not alternate vertices and edges" };
  const ordered = [];
  for (let i = 1; i < path.length; i += 2) {
    if (sqlRid(path[i]) === null) return { error: "The route contains something that is not a record id" };
    if (edgeByRid[path[i]] === undefined) return { error: "The route is not complete: a vertex or edge of it was not returned" };
    ordered.push(edgeByRid[path[i]]);
  }
  if (ordered.length === 0) return { error: "The route has no edges" };
  if (ordered.length > options.maxDepth) return { error: "The route has " + ordered.length + " hops, more than the limit of " + options.maxDepth };
  if (vertexByRid[source] === undefined) return { error: "The route is not complete: a vertex or edge of it was not returned" };

  const steps = [{ kind: "vertex", rid: source, vertex: vertexByRid[source] }];
  const visited = {};
  visited[source] = true;
  let current = source;
  for (let i = 0; i < ordered.length; i++) {
    const hop = ordered[i];
    let next;
    let forward;
    if (options.direction === "OUT") {
      if (hop.o !== current) return { error: "An edge of the route does not follow the requested direction" };
      next = hop.i;
      forward = true;
    } else if (options.direction === "IN") {
      if (hop.i !== current) return { error: "An edge of the route does not follow the requested direction" };
      next = hop.o;
      forward = false;
    } else if (hop.o === current) {
      next = hop.i;
      forward = true;
    } else if (hop.i === current) {
      next = hop.o;
      forward = false;
    } else {
      return { error: "An edge of the route does not connect to the vertex before it" };
    }

    if (visited[next]) return { error: "The route visits a vertex twice" };
    if (vertexByRid[next] === undefined) return { error: "The route is not complete: a vertex or edge of it was not returned" };
    visited[next] = true;
    steps.push({ kind: "edge", rid: hop.r, edge: hop, forward: forward });
    steps.push({ kind: "vertex", rid: next, vertex: vertexByRid[next] });
    current = next;
  }
  if (current !== target) return { error: "The route does not end at the selected vertex" };

  return { steps: steps, hops: ordered.length, source: source, target: target };
}

/**
 * The preview: the verified steps, each marked with whether the canvas has it, plus the raw vertices and edges that
 * are missing. isVertexLoaded(rid) and isEdgeLoaded(rid) say what the canvas has right now.
 */
function graphPathDescribe(walk, isVertexLoaded, isEdgeLoaded) {
  const steps = [];
  const missingVertices = [];
  const missingEdges = [];
  for (let i = 0; i < walk.steps.length; i++) {
    const step = Object.assign({}, walk.steps[i]);
    if (step.kind === "vertex") {
      step.onCanvas = isVertexLoaded(step.rid);
      if (!step.onCanvas) missingVertices.push(step.vertex);
    } else {
      step.onCanvas = isEdgeLoaded(step.rid);
      if (!step.onCanvas) missingEdges.push(step.edge);
    }
    steps.push(step);
  }
  return { source: walk.source, target: walk.target, hops: walk.hops, steps: steps, missingVertices: missingVertices, missingEdges: missingEdges };
}

// ----- The dialog -----

// The endpoints are RIDs: they are usually the two selected vertices, but either may be chosen by name from the database
// (Find), in which case it is not on the canvas and `info` remembers what the search said about it.
var graphPath = { seq: 0, cy: null, source: null, target: null, preview: null, info: {}, find: { which: null, seq: 0, rows: null } };

/** An answer is current only for the request it was asked by: not cancelled, edited, or moved to another database or canvas. */
function graphPathIsCurrent(token) {
  return token.seq === graphPath.seq && token.cy === globalCy && token.database === getCurrentDatabase();
}

function graphPathVertexText(rid) {
  if (rid == null) return "(choose a vertex)";
  const node = globalCy != null ? globalCy.getElementById(rid) : null;
  if (node == null || node.empty()) {
    const known = graphPath.info[rid];
    return known ? (known.type ? known.type + " " : "") + (known.label ? known.label + " " : "") + rid + " (not on the canvas)" : rid;
  }
  const data = node.data();
  const label = data.label || data.fullLabel || "";
  return (data.type ? data.type + " " : "") + (label ? label + " " : "") + rid;
}

function graphPathSetStatus(message, kind) {
  $("#graphPathStatus")
    .text(message)
    .removeClass("text-muted text-danger text-success text-warning")
    .addClass(kind || "text-muted");
}

function graphPathClearPreview() {
  graphPath.preview = null;
  $("#graphPathSteps").empty();
  $("#graphPathLegend").prop("hidden", true);
  $("#graphPathAdd").prop("disabled", true);
}

/** A field or an endpoint changed, the dialog closed or a new search started: whatever was asked before is moot. */
function graphPathInvalidate() {
  graphPath.seq++;
  graphPathClearPreview();
  graphPathSetStatus("");
  $("#graphPathSearch").prop("disabled", false);
}

function graphPathRenderEndpoints() {
  $("#graphPathFrom").text(graphPathVertexText(graphPath.source));
  $("#graphPathTo").text(graphPathVertexText(graphPath.target));
}

function shortestPath() {
  if (globalCy == null) return;
  const selected = globalCy.nodes(":selected");
  if (selected.length > 2) {
    globalAlert("Shortest path", "Select at most 2 vertices: the others can be chosen by name in the dialog", "info");
    return;
  }

  graphPathInvalidate();
  graphPath.cy = globalCy;
  graphPath.info = {};
  // The selected vertices are the endpoints; any that is missing is chosen in the dialog, by name, from the database
  graphPath.source = selected.length > 0 ? selected[0].id() : null;
  graphPath.target = selected.length > 1 ? selected[1].id() : null;
  graphPathFindClose();
  $("#graphPathDirection").val("BOTH");
  $("#graphPathTypes").val("");
  $("#graphPathHops").val(GRAPH_PATH_DEFAULT_HOPS);
  graphPathRenderEndpoints();
  bootstrap.Modal.getOrCreateInstance(document.getElementById("graphPathModal")).show();
}

function graphPathSwap() {
  graphPathFindClose();
  const source = graphPath.source;
  graphPath.source = graphPath.target;
  graphPath.target = source;
  graphPathInvalidate();
  graphPathRenderEndpoints();
}

function graphPathHideDialog() {
  const el = document.getElementById("graphPathModal");
  const modal = bootstrap.Modal.getInstance(el);
  if (modal != null) modal.hide();
}

/** The canvas the dialog was opened for is still the one showing. */
function graphPathCanvasIsCurrent() {
  return globalCy != null && globalCy === graphPath.cy;
}

/** Both endpoints are chosen, and still on the canvas the dialog was opened for (what the canvas search needs). */
function graphPathEndpointsLoaded() {
  return (
    graphPathCanvasIsCurrent() &&
    graphPath.source != null &&
    graphPath.target != null &&
    globalCy.getElementById(graphPath.source).nonempty() &&
    globalCy.getElementById(graphPath.target).nonempty()
  );
}

/** On canvas: the shortest route among what is loaded, selected; "No path on canvas" when there is none. */
function graphPathOnCanvas() {
  if (!graphPathEndpointsLoaded()) {
    graphPathSetStatus("Both vertices have to be on the canvas for this. Use Search database to find a route to one that is not.", "text-warning");
    return;
  }
  const dijkstra = globalCy.elements().dijkstra(globalCy.getElementById(graphPath.source));
  const distance = dijkstra.distanceTo(globalCy.getElementById(graphPath.target));
  if (!Number.isFinite(distance)) {
    graphPathClearPreview();
    graphPathSetStatus("No path on canvas. Use Search database to look beyond the loaded graph.", "text-warning");
    return;
  }

  graphOperationInBatch(function () {
    dijkstra.pathTo(globalCy.getElementById(graphPath.target)).select();
  });
  graphPathHideDialog();
}

function graphPathConstraintsText(options) {
  const direction = { BOTH: "either direction", OUT: "outgoing only", IN: "incoming only" }[options.direction];
  const types = options.edgeTypeNames ? "relationship types " + options.edgeTypeNames.join(", ") : "any relationship type";
  return direction + ", " + types + ", up to " + options.maxDepth + (options.maxDepth === 1 ? " hop" : " hops");
}

function graphPathErrorMessage(jqXHR, textStatus) {
  if (textStatus === "timeout") return "The search timed out";
  try {
    const json = JSON.parse(jqXHR.responseText);
    return String(json.detail || json.error || "The search failed").replace(/\s+/g, " ").substring(0, 200);
  } catch (e) {
    return String(jqXHR.responseText || "The search failed").replace(/\s+/g, " ").substring(0, 200);
  }
}

function graphPathRenderPreview(preview) {
  const $steps = $("#graphPathSteps").empty();
  let againstTravel = false;
  for (let i = 0; i < preview.steps.length; i++) {
    const step = preview.steps[i];
    const $item = $("<li>", { class: "graph-path-step graph-path-" + step.kind });
    if (step.kind === "vertex") {
      const data = step.vertex;
      $item.append($("<span>", { class: "badge text-bg-secondary graph-path-type" }).text(data.t));
      const label = graphPathPropertyLabel(data.p);
      if (label) $item.append($("<span>", { class: "graph-path-label" }).text(label));
    } else {
      if (!step.forward) againstTravel = true;
      $item.append($("<span>", { class: "graph-path-arrow", title: step.forward ? "The edge points along the route" : "The edge points against the route" }).text(step.forward ? "↓" : "↑"));
      $item.append($("<span>", { class: "graph-path-label" }).text(step.edge.t));
    }
    $item.append($("<span>", { class: "graph-path-rid text-muted" }).text(step.rid));
    $item.append($("<span>", { class: "badge ms-auto " + (step.onCanvas ? "text-bg-success" : "text-bg-warning") }).text(step.onCanvas ? "on canvas" : "will be added"));
    $steps.append($item);
  }
  $("#graphPathLegend").prop("hidden", !againstTravel);

  const addVertices = preview.missingVertices.length;
  const addEdges = preview.missingEdges.length;
  const route = preview.hops + (preview.hops === 1 ? " hop" : " hops");
  graphPathSetStatus(
    addVertices + addEdges === 0
      ? "Route of " + route + ". Every vertex and edge of it is already on the canvas; Add path highlights it."
      : "Route of " + route + ". Add path adds " + addVertices + (addVertices === 1 ? " vertex" : " vertices") + " and " + addEdges + (addEdges === 1 ? " edge" : " edges") + ".",
    "text-success"
  );
  $("#graphPathAdd").prop("disabled", false);
}

/** A name for a vertex in the preview: its name, title or label property when it has one. */
function graphPathPropertyLabel(properties) {
  const names = ["name", "title", "label"];
  for (let i = 0; i < names.length; i++) {
    const value = properties != null ? properties[names[i]] : null;
    if (typeof value === "string" && value !== "") return value;
  }
  return "";
}

/** Verifies and previews an answer. The preview is shown only when the route is complete and real. */
function graphPathShowRoute(options, path, vertices, edges) {
  const walk = graphPathWalk(path, vertices, edges, graphPath.source, graphPath.target, options);
  if (walk.error) {
    graphPathSetStatus("The database returned a route that cannot be used: " + walk.error, "text-danger");
    return;
  }
  graphPath.preview = graphPathDescribe(
    walk,
    function (rid) {
      return globalCy.getElementById(rid).nonempty();
    },
    function (rid) {
      return globalCy.getElementById(rid).nonempty();
    }
  );
  graphPathRenderPreview(graphPath.preview);
}

/** Search database: one request for the route, one more only when the answer did not carry every element of it. */
function graphPathSearch() {
  if (!graphPathCanvasIsCurrent()) {
    graphPathSetStatus("The canvas this was opened from is no longer showing", "text-danger");
    return;
  }
  if (graphPath.source == null || graphPath.target == null) {
    graphPathSetStatus("Choose both vertices: select them on the canvas or find them by name", "text-danger");
    return;
  }
  const built = graphPathBuildOptions({ direction: $("#graphPathDirection").val(), edgeTypes: $("#graphPathTypes").val(), maxHops: $("#graphPathHops").val() });
  if (built.error) {
    graphPathSetStatus(built.error, "text-danger");
    return;
  }
  const options = built.options;
  const request = graphPathCommand(graphPath.source, graphPath.target, options);
  if (request === null) {
    graphPathSetStatus("Choose two different vertices", "text-danger");
    return;
  }

  graphPathClearPreview();
  const database = getCurrentDatabase();
  const token = { seq: ++graphPath.seq, cy: globalCy, database: database };
  graphPathSetStatus("Searching the database...");
  $("#graphPathSearch").prop("disabled", true);

  const fail = function (jqXHR, textStatus) {
    if (!graphPathIsCurrent(token)) return;
    $("#graphPathSearch").prop("disabled", false);
    graphPathSetStatus("The search failed: " + graphPathErrorMessage(jqXHR, textStatus), "text-danger");
  };
  const query = function (command, params, done) {
    jQuery
      .ajax({
        type: "POST",
        url: "api/v1/query/" + encodeDatabaseName(database),
        data: JSON.stringify({ language: "sql", command: command, params: params, serializer: "studio" }),
        timeout: GRAPH_PATH_TIMEOUT_MS,
        beforeSend: function (xhr) {
          xhr.setRequestHeader("Authorization", globalCredentials);
        },
      })
      .done(function (data) {
        if (!graphPathIsCurrent(token)) return;
        done(data);
      })
      .fail(fail);
  };

  query(request.command, request.params, function (data) {
    const result = data.result || {};
    const first = Array.isArray(result.records) ? result.records[0] : null;
    const path = first != null ? first.path : null;
    $("#graphPathSearch").prop("disabled", false);
    if (data.truncated === true || !Array.isArray(path)) {
      graphPathSetStatus("The database answer was incomplete, so no route is shown", "text-danger");
      return;
    }
    if (path.length === 0) {
      graphPathSetStatus("No path within these constraints (" + graphPathConstraintsText(options) + "). Try more hops or other relationship types.", "text-warning");
      return;
    }

    const vertices = result.vertices || [];
    const edges = result.edges || [];
    const missing = graphPathUnresolved(path, vertices, edges);
    if (missing.length === 0) {
      graphPathShowRoute(options, path, vertices, edges);
      return;
    }

    // The answer named elements it did not carry: fetch exactly those, validated, and look again
    $("#graphPathSearch").prop("disabled", true);
    query("SELECT FROM [" + missing.join(",") + "]", {}, function (extra) {
      $("#graphPathSearch").prop("disabled", false);
      const more = extra.result || {};
      graphPathShowRoute(options, path, vertices.concat(more.vertices || []), edges.concat(more.edges || []));
    });
  });
}

/** Add path: the missing pieces go onto the canvas, the whole route is highlighted; any refusal leaves the graph as it was. */
function graphPathAdd() {
  if (graphPath.preview == null || !graphPathCanvasIsCurrent()) {
    graphPathSetStatus("The canvas this was opened from is no longer showing", "text-danger");
    return;
  }
  const result = commitPathPreview(graphPath.preview);
  if (!result.ok) {
    graphPathSetStatus("Nothing was added: " + result.error, "text-danger");
    return;
  }
  graphPathHideDialog();
  globalNotify("Shortest path", "Added " + result.vertices + (result.vertices === 1 ? " vertex" : " vertices") + " and " + result.edges + (result.edges === 1 ? " edge" : " edges") + " to the canvas", "info");
}

// ----- Choosing an endpoint by name -----
//
// Each endpoint has a Find button. The text is matched against the vertices on the canvas as it is typed (no request), and
// the explicit Search looks in the database, by exact RID or through a full-text index the user picks, exactly as the
// Graph search box does: the rows of both are merged by RID. Choosing a row sets the endpoint, loaded or not; the route
// search then runs between the two RIDs, and Add path puts the endpoints that are missing on the canvas with the route.

function graphPathFindIsCurrent(token) {
  return token.seq === graphPath.find.seq && token.cy === globalCy && token.database === getCurrentDatabase() && token.text === graphPathFindText();
}

function graphPathFindText() {
  return String($("#graphPathFindText").val() || "").trim();
}

function graphPathFindClose() {
  graphPath.find = { which: null, seq: graphPath.find.seq + 1, rows: null };
  $("#graphPathFind").prop("hidden", true);
}

/** Opens the finder for the From or the To endpoint. */
function graphPathFindOpen(which) {
  graphPath.find = { which: which, seq: graphPath.find.seq + 1, rows: null };
  $("#graphPathFindWhich").text(which === "from" ? "From" : "To");
  $("#graphPathFindText").val("");
  $("#graphPathFindRows").empty();
  $("#graphPathFindStatus").text("");
  $("#graphPathFindRun").prop("disabled", false);
  $("#graphPathFind").prop("hidden", false);
  graphFinderEnsureIndexes(graphPathFindFillSources);
  $("#graphPathFindText").trigger("focus");
}

function graphPathFindFrom() {
  graphPathFindOpen("from");
}

function graphPathFindTo() {
  graphPathFindOpen("to");
}

/** The source choices, as in the Graph search box: the exact RID (only while the text is one) and every full-text index. */
function graphPathFindFillSources() {
  const $source = $("#graphPathFindSource");
  const current = $source.val();
  const isRid = sqlRid(graphPathFindText()) !== null;
  const indexes = graphFinder.indexes || [];

  $source.empty();
  $source.append($("<option>", { value: "rid" }).prop("disabled", !isRid).text("Exact record id"));
  for (let i = 0; i < indexes.length; i++) $source.append($("<option>", { value: "index:" + indexes[i].name }).text(indexes[i].name));

  let chosen = current;
  if (!chosen || $source.find("option").filter(function () { return this.value === chosen && !this.disabled; }).length === 0)
    chosen = isRid ? "rid" : indexes.length > 0 ? "index:" + indexes[0].name : "rid";
  $source.val(chosen);

  if (graphFinder.indexes !== null && indexes.length === 0 && $("#graphPathFindStatus").text() === "")
    $("#graphPathFindStatus").text("This database has no full-text index. Only an exact record id (such as #12:0) can be looked up.");
}

function graphPathFindRowElement(row) {
  const $row = $("<button>", { type: "button", class: "graph-finder-row list-group-item list-group-item-action" });
  $row.attr("data-on-click", "graphPathPickEndpoint").attr("data-args", JSON.stringify([row.rid])).attr("data-rid", row.rid);
  if (row.disabledReason) $row.prop("disabled", true);

  const $line = $("<span>", { class: "graph-finder-line" });
  if (row.type) $line.append($("<span>", { class: "badge text-bg-secondary graph-finder-type" }).text(row.type));
  if (row.label) $line.append($("<span>", { class: "graph-finder-label" }).text(row.label));
  $line.append($("<span>", { class: "graph-finder-rid text-muted" }).text(row.rid));
  $row.append($line);
  const facts = (row.snippet ? [row.snippet.field + ": " + row.snippet.value] : []).concat(row.details || []);
  if (facts.length > 0) $row.append($("<span>", { class: "graph-finder-snippet text-muted" }).text(facts.join(" · ")));
  $row.append($("<span>", { class: "graph-finder-snippet text-muted" }).text(row.onCanvas ? "on the canvas" : "in the database"));
  if (row.disabledReason) $row.append($("<span>", { class: "graph-finder-reason text-warning" }).text(row.disabledReason));
  return $row;
}

/** The rows for the typed text: the canvas's matches, then the database's rows from the last Search, merged by RID. */
function graphPathFindRender() {
  const text = graphPathFindText();
  const $rows = $("#graphPathFindRows").empty();
  if (text === "" || globalCy == null) return;

  const nodes = globalCy.nodes().map(function (n) {
    return n.data();
  });
  const local = graphFinderLocalRows(nodes, text, GRAPH_FINDER_ROW_LIMIT);
  const rows = graphFinderMergeRows(local.rows, graphPath.find.rows || [], function (rid) {
    return globalCy.getElementById(rid).nonempty();
  });
  graphPath.find.shown = rows;
  if (rows.length === 0) $rows.append($("<div>", { class: "graph-finder-empty text-muted" }).text("No vertex on the canvas matches. Search the database."));
  for (let i = 0; i < rows.length; i++) $rows.append(graphPathFindRowElement(rows[i]));
  if (local.total > local.rows.length) $rows.append($("<div>", { class: "graph-finder-empty text-muted" }).text(local.total - local.rows.length + " more on the canvas. Keep typing to narrow the list"));
}

/** Typing lists the canvas's matches only; what a database search found was for other text, so it goes. */
function graphPathFindOnInput() {
  graphPath.find.seq++;
  graphPath.find.rows = null;
  $("#graphPathFindStatus").text("");
  $("#graphPathFindRun").prop("disabled", false);
  graphPathFindFillSources();
  graphPathFindRender();
}

/** The explicit database search for the endpoint being chosen. A failure or a stale answer changes nothing. */
function graphPathFindSearch() {
  if (!getCurrentDatabase() || globalCy == null || graphPath.find.which == null) return;

  const text = graphPathFindText();
  const token = { seq: ++graphPath.find.seq, cy: globalCy, database: getCurrentDatabase(), text: text };
  $("#graphPathFindStatus").text("Searching the database...");
  $("#graphPathFindRun").prop("disabled", true);

  graphFinderQueryDatabase(
    text,
    $("#graphPathFindSource").val(),
    function () {
      return graphPathFindIsCurrent(token);
    },
    function (rows, notice) {
      $("#graphPathFindRun").prop("disabled", false);
      graphPath.find.rows = rows;
      $("#graphPathFindStatus").text(notice);
      graphPathFindRender();
    },
    function (message) {
      $("#graphPathFindRun").prop("disabled", false);
      $("#graphPathFindStatus").text(message);
    }
  );
}

/** A row was chosen: it becomes the endpoint, whether or not it is on the canvas. */
function graphPathPickEndpoint(rid) {
  const safe = sqlRid(rid);
  if (safe === null || graphPath.find.which == null) return;
  const other = graphPath.find.which === "from" ? graphPath.target : graphPath.source;
  if (safe === other) {
    $("#graphPathFindStatus").text("That is the other endpoint: choose a different vertex");
    return;
  }

  const rows = graphPath.find.shown || [];
  for (let i = 0; i < rows.length; i++) if (rows[i].rid === safe) graphPath.info[safe] = { type: rows[i].type, label: rows[i].label };
  if (graphPath.find.which === "from") graphPath.source = safe;
  else graphPath.target = safe;

  graphPathFindClose();
  graphPathInvalidate();
  graphPathRenderEndpoints();
}

$(document).on("input change", "#graphPathDirection, #graphPathTypes, #graphPathHops", graphPathInvalidate);
$(document).on("input", "#graphPathFindText", graphPathFindOnInput);
document.addEventListener("hidden.bs.modal", function (event) {
  if (event.target.id === "graphPathModal") {
    graphPathFindClose();
    graphPathInvalidate();
    graphPath.cy = null;
  }
});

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
