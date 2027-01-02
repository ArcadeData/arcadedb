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

var graphPath = { seq: 0, cy: null, source: null, target: null, preview: null };

/** An answer is current only for the request it was asked by: not cancelled, edited, or moved to another database or canvas. */
function graphPathIsCurrent(token) {
  return token.seq === graphPath.seq && token.cy === globalCy && token.database === getCurrentDatabase();
}

function graphPathVertexText(rid) {
  const node = globalCy != null ? globalCy.getElementById(rid) : null;
  if (node == null || node.empty()) return rid;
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
  if (selected.length != 2) {
    globalAlert("Shortest path", "Select 2 vertices first", "info");
    return;
  }

  graphPathInvalidate();
  graphPath.cy = globalCy;
  graphPath.source = selected[0].id();
  graphPath.target = selected[1].id();
  $("#graphPathDirection").val("BOTH");
  $("#graphPathTypes").val("");
  $("#graphPathHops").val(GRAPH_PATH_DEFAULT_HOPS);
  graphPathRenderEndpoints();
  bootstrap.Modal.getOrCreateInstance(document.getElementById("graphPathModal")).show();
}

function graphPathSwap() {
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

/** Both endpoints must still be on the canvas the dialog was opened for. */
function graphPathEndpointsLoaded() {
  return globalCy != null && globalCy === graphPath.cy && globalCy.getElementById(graphPath.source).nonempty() && globalCy.getElementById(graphPath.target).nonempty();
}

/** On canvas: the shortest route among what is loaded, selected; "No path on canvas" when there is none. */
function graphPathOnCanvas() {
  if (!graphPathEndpointsLoaded()) {
    graphPathSetStatus("The selected vertices are no longer on the canvas", "text-danger");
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
  if (!graphPathEndpointsLoaded()) {
    graphPathSetStatus("The selected vertices are no longer on the canvas", "text-danger");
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
  if (graphPath.preview == null || !graphPathEndpointsLoaded()) {
    graphPathSetStatus("The selected vertices are no longer on the canvas", "text-danger");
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

$(document).on("input change", "#graphPathDirection, #graphPathTypes, #graphPathHops", graphPathInvalidate);
document.addEventListener("hidden.bs.modal", function (event) {
  if (event.target.id === "graphPathModal") {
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
