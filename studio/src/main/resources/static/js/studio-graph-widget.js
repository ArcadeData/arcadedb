// The class an element of a vertex or edge type carries in the graph, and the one its style selector names. A type name is
// free-form (`My Type`, `a.b`, `T:1`, `T[3]`, `it's`), and a Cytoscape class list is split on spaces and a selector reads
// `.`, `:`, `[`, `#` and `>` as syntax, so the name itself cannot be the class: the elements of such a type matched none of
// their type's style rules and were drawn in the default grey. The class is the name with every character that is not a
// letter, a digit or `-` written as `_<hex code point>_`, behind a `t_` prefix that keeps it from meeting a class of the
// graph's own (`physics-pinned`). The encoding is reversible, so two types never share a class.
function graphTypeClass(type) {
  let encoded = "";
  for (const ch of String(type)) encoded += /[A-Za-z0-9-]/.test(ch) ? ch : "_" + ch.codePointAt(0).toString(16) + "_";
  return "t_" + encoded;
}

var globalRenderedVerticesRID = {};
var globalTotalEdges = 0;
var globalSelected = null;
// The database the graph on the canvas was loaded from: "Add to graph" refuses to merge the result of another one into it
var globalGraphDatabase = null;
var globalGraphAppendBusy = false;

function renderGraph() {
  if (globalResultset == null) return;

  physicsStop();
  globalCy = null;

  loadGraphTypeStyles();
  $("#settingGraphSpacing").val(globalGraphSettings.graphSpacing);
  $("#settingGraphSpacingVal").text(globalGraphSettings.graphSpacing);
  $("#settingNodeSize").val(globalGraphSettings.nodeSize || 25);
  $("#settingNodeSizeVal").text(globalGraphSettings.nodeSize || 25);
  $("#settingDefaultLabel").val(graphDefaultLabelSetting(globalGraphSettings.defaultLabel));
  let maxLabelVal = globalGraphSettings.maxLabelLength || 45;
  $("#settingMaxLabel").val(maxLabelVal);
  $("#settingMaxLabelVal").text(maxLabelVal == 0 ? "off" : maxLabelVal);
  physicsUpdateControls();

  let elements = [];
  globalRenderedVerticesRID = {};

  globalTotalEdges = 0;

  for (let i in globalResultset.vertices) {
    let vertex = globalResultset.vertices[i];
    assignTypeColor(vertex.t);
    assignProperties(vertex);
  }

  for (let i in globalResultset.edges) {
    let edge = globalResultset.edges[i];
    assignTypeColor(edge.t);
    assignProperties(edge);
  }

  let reachedMax = false;
  for (let i in globalResultset.vertices) {
    let vertex = globalResultset.vertices[i];

    let rid = vertex["r"];
    if (rid == null) continue;

    let v = { data: createVertex(vertex), classes: graphTypeClass(vertex["t"]) };
    elements.push(v);

    globalRenderedVerticesRID[rid] = true;

    if (elements.length >= globalGraphMaxResult) {
      reachedMax = true;
      break;
    }
  }

  for (let i in globalResultset.edges) {
    let edge = globalResultset.edges[i];
    if (globalRenderedVerticesRID[edge.i] && globalRenderedVerticesRID[edge.o]) {
      // DISPLAY ONLY EDGES RELATIVE TO VERTICES THAT ARE PART OF THE GRAPH
      elements.push({ data: createEdge(edge), classes: graphTypeClass(edge["t"]) });
      ++globalTotalEdges;
    }
  }

  let randomize = false;
  if (globalGraphSettings._spacingChanged) {
    randomize = true;
    globalGraphSettings._spacingChanged = false;
  }

  globalLayout = {
    name: "fcose",
    animate: true,
    animationDuration: 500,
    nodeSeparation: globalGraphSettings.graphSpacing * 3,
    idealEdgeLength: globalGraphSettings.graphSpacing * 3,
    quality: "default",
    randomize: randomize,
    fit: true,
    padding: 30,
  };

  graphRefreshTheme();

  let styles = [
    {
      selector: "node",
      style: {
        label: "data(label)",
        width: "data(size)",
        height: "data(size)",
        "border-color": "gray",
        "border-width": 0,
        "text-valign": "center",
        "text-halign": "center",
        "text-wrap": "wrap",
        "text-max-width": "data(size)",
        "z-index-compare": "manual",
        "z-index": 2,
      },
    },
    {
      selector: "edge",
      style: {
        width: 1,
        label: "data(label)",
        color: "gray",
        "line-color": "gray",
        "target-arrow-color": "gray",
        "target-arrow-shape": "triangle",
        "curve-style": "bezier",
        "edge-text-rotation": "autorotate",
        "text-outline-color": function () {
          return globalGraphTheme.background;
        },
        "text-outline-width": 4,
        "z-index-compare": "manual",
        "z-index": 1,
      },
    },
  ];

  assignStyles(styles);

  // HIDDEN BY THE GRAPH FILTER: AFTER THE TYPE STYLES SO NOTHING OVERRIDES IT (js/studio-graph-filter.js)
  styles.push(graphFilterStyleRule());

  // PINNED BY LIVE PHYSICS (dragged nodes stay where released); BEFORE :selected SO SELECTION STILL WINS
  styles.push({
    selector: "node." + PHYSICS_PINNED_CLASS,
    style: { "border-width": 3, "border-style": "dashed", "border-color": "#555" },
  });

  // THE VERTEX THE FINDER JUST CENTRED ON; BEFORE :selected SO SELECTION STILL WINS
  styles.push({
    selector: "node.finder-hit",
    style: { "border-width": 6, "border-color": "#f0ad4e" },
  });

  // ADD SELECTED STYLES TO GET PRIORITY OVER OTHER STYLES
  styles.push({
    selector: "node:selected",
    style: {
      color: "red",
      "border-color": "red",
      "border-width": 10,
      "z-index-compare": "manual",
      "z-index": 3,
    },
  });

  // A BIG GRAPH SHOWS NO EDGE LABELS UNTIL THE EDGE IS SELECTED OR THE POINTER IS ON ONE OF ITS ENDS: A LABEL ON EVERY
  // EDGE IS A WALL OF TEXT THAT HIDES THE NODES
  styles.push({ selector: "edge." + GRAPH_EDGE_LABEL_HIDDEN_CLASS, style: { "text-opacity": 0 } });
  styles.push({ selector: "edge." + GRAPH_EDGE_FOCUS_CLASS, style: { "text-opacity": 1, "z-index-compare": "manual", "z-index": 3 } });

  styles.push({
    selector: "edge:selected",
    style: {
      color: "red",
      "line-color": "red",
      width: 10,
      "text-opacity": 1,
      "z-index-compare": "manual",
      "z-index": 3,
    },
  });

  // Each query tab keeps its own canvas element: this one replaces the active tab's previous canvas
  globalCy = cytoscape({
    container: queryGraphContainer(),
    elements: elements,
    style: styles,
    maxZoom: 2.0,
  });
  queryGraphRegister(globalCy);

  initGraph();
  graphFilterReset();

  globalGraphDatabase = getCurrentDatabase();

  let warning = null;
  if (reachedMax) {
    warning = "Returned more than " + globalGraphMaxResult + " items, partial results will be returned. Consider setting a limit in the query.";
    globalNotify("Warning", warning, "warning");
  }

  updateGraphStatus(warning);
  updateGraphAppendButton();
}

/**
 * The key of an edge that carries no record id: its type, endpoints and properties. Two such edges with the same key
 * cannot be told apart, so a second append of the same result must not draw the edge twice.
 */
function edgeIdentityKey(type, outRid, inRid, properties) {
  return type + "\u0000" + outRid + "\u0000" + inRid + "\u0000" + JSON.stringify(properties || {});
}

/** The key a result row is deduplicated by: its record id, or its whole content for a projection without one. */
function recordIdentityKey(row) {
  const rid = row != null ? row["@rid"] : null;
  return rid != null ? String(rid) : JSON.stringify(row);
}

/** Lays out the vertices just added to the graph only, so the positions of the ones already there are preserved. */
function layoutAddedNodes(nodes) {
  nodes
    .layout({
      name: "fcose",
      animate: true,
      animationDuration: 300,
      nodeSeparation: globalGraphSettings.graphSpacing * 3,
      idealEdgeLength: globalGraphSettings.graphSpacing * 3,
      quality: "default",
      randomize: true,
      fit: false,
    })
    .run();
}

/** Adds the style rules of the types first seen in an appended result: the initial render built the rules of the ones it drew. */
function applyGraphTypeStyles() {
  const typeStyles = assignStyles();
  for (const i in typeStyles) globalCy.style().selector(typeStyles[i].selector).style(typeStyles[i].style);
  globalCy.style().update();
}

/**
 * What an append did, as one of: "noGraphElements" (the result had no vertices and no edges, e.g. only table rows),
 * "truncated" (some vertices were refused at the max-result limit), "added" (something new is on the canvas) or
 * "nothingNew" (everything returned was already there, or could not be drawn without its endpoint).
 */
function classifyAppendResult(summary) {
  if (!summary.hadGraphElements) return "noGraphElements";
  if (summary.truncated) return "truncated";
  if (summary.addedVertices > 0 || summary.addedEdges > 0) return "added";
  return "nothingNew";
}

function pluralCount(count, singular, plural) {
  return count + " " + (count == 1 ? singular : plural);
}

/** The notification (and, for a limit hit, the status-bar warning) that tells the user what an append did. */
function describeAppendResult(summary) {
  const added = pluralCount(summary.addedVertices, "vertex", "vertices") + " and " + pluralCount(summary.addedEdges, "edge", "edges");

  switch (summary.outcome) {
    case "noGraphElements":
      return { type: "info", title: "Add to graph", message: "The query returned no graph elements (vertices or edges), the graph is unchanged." };
    case "truncated": {
      const refused = pluralCount(summary.refusedVertices, "vertex", "vertices");
      return {
        type: "warning",
        title: "Add to graph",
        message: "Added " + added + ". " + refused + " not added: the graph reached the limit of " + globalGraphMaxResult + " vertices.",
        warning: "the graph reached the limit of " + globalGraphMaxResult + " vertices, " + refused + " not added.",
      };
    }
    case "added":
      return { type: "success", title: "Add to graph", message: "Added " + added + " to the graph." };
    default: {
      const orphans = pluralCount(summary.orphanEdges, "edge", "edges") + " could not be drawn because an endpoint is not in the graph.";
      let message = "Nothing new: all returned elements were already in the graph.";
      if (summary.skippedVertices == 0 && summary.skippedEdges == 0)
        message = summary.orphanEdges > 0 ? "Nothing added: " + orphans : "Nothing new to add.";
      else if (summary.orphanEdges > 0) message += " " + orphans;
      return { type: "info", title: "Add to graph", message: message };
    }
  }
}

/** Tells the user what an append did: a toast, and the status line under the graph. Does nothing for a null summary. */
function reportAppendResult(summary) {
  if (summary == null) return;

  const report = describeAppendResult(summary);
  globalNotify(report.title, report.message, report.type);
  updateGraphStatus(report.warning != null ? report.warning : null);
}

/**
 * Why a query cannot be added to the graph right now, or null when it can. The caller passes what only the page can
 * read: the current database, the editor language and the id of the active result tab.
 */
function graphAppendBlockedReason(database, language, activeTab) {
  if (globalGraphAppendBusy) return "A query is already being added to the graph.";
  if (database == null || database === "") return "Select a database first.";
  if (vecModeForLanguage(language) != null || chartIsPromQL(language))
    return "The results of this language are not a graph and cannot be added to one. Use Run.";
  if (globalCy == null || globalResultset == null)
    return "There is no graph to add to. Run a query that returns a graph first.";
  if (globalGraphDatabase !== database)
    return "The graph on the canvas was loaded from database " + globalGraphDatabase + ", not " + database + ". Use Run to replace it.";
  if (activeTab !== "tab-graph-sel") return "Open the Graph tab to add to the graph.";
  return null;
}

/** Enables the "Add to graph" button only when a query can be added to the graph, and says why it cannot otherwise. */
function updateGraphAppendButton() {
  const reason = graphAppendBlockedReason(getCurrentDatabase(), $("#inputLanguage").val(), $("#tabs-command .active").attr("id"));
  $("#addToGraphButton")
    .prop("disabled", reason != null)
    .attr("title", reason != null ? "Add to graph: " + reason : "Add to graph: run the query and add its result to the graph (the graph is kept)");
}

/**
 * Appends new query results to the existing graph (cumulative mode).
 *
 * Skips vertices and edges already on the canvas, never draws an edge whose endpoint is not on it, stops adding
 * vertices at the max-result limit (the one renderGraph enforces), and runs the layout on the new vertices only, so
 * the positions, pins and filters of the graph are kept. Rows of the result are merged only when something new was
 * drawn, and only the ones not already merged, so a repeated append does not grow the result set.
 *
 * options.position ({x, y}) puts the added vertex exactly there and skips the layout, for a caller that has to know where
 * it landed: an animated layout would still be moving it.
 *
 * Returns a summary {addedVertices, addedEdges, skippedVertices, skippedEdges, orphanEdges, refusedVertices,
 * truncated, hadGraphElements, outcome}: skipped* count duplicates, orphanEdges the edges without an endpoint on the
 * canvas, refusedVertices the vertices refused at the limit, outcome the classifyAppendResult() of all that. Returns
 * null when there is no graph to append to.
 */
function appendToGraph(newResult, options) {
  if (globalCy == null || globalResultset == null || newResult == null) return null;

  // a caller that has to know where the vertex landed (the vertex finder centres the canvas on it) places it itself
  const position = options != null ? options.position : null;

  const vertices = newResult.vertices || [];
  const edges = newResult.edges || [];

  const summary = {
    addedVertices: 0,
    addedEdges: 0,
    skippedVertices: 0,
    skippedEdges: 0,
    orphanEdges: 0,
    refusedVertices: 0,
    truncated: false,
    hadGraphElements: vertices.length > 0 || edges.length > 0,
    outcome: null,
  };

  if (!summary.hadGraphElements) {
    summary.outcome = classifyAppendResult(summary);
    return summary;
  }

  if (globalResultset.vertices == null) globalResultset.vertices = [];
  if (globalResultset.edges == null) globalResultset.edges = [];
  if (globalResultset.records == null) globalResultset.records = [];

  const addedNodes = [];
  let renderedVertices = Object.keys(globalRenderedVerticesRID).length;
  let edgeKeys = null;

  // The types on the canvas: a type that is not there yet needs its style rules
  const knownTypes = new Set();
  let newType = false;
  globalCy.elements().forEach(function (e) {
    knownTypes.add(e.data("type"));
  });

  // A throw inside a batch (Cytoscape refuses a second element with the same id) must not leave the graph wedged mid-batch
  globalCy.startBatch();
  try {
    for (let i = 0; i < vertices.length; ++i) {
      const vertex = vertices[i];
      const rid = vertex["r"];
      if (rid == null) continue;

      if (globalRenderedVerticesRID[rid]) {
        ++summary.skippedVertices;
        continue;
      }

      if (renderedVertices >= globalGraphMaxResult) {
        summary.truncated = true;
        ++summary.refusedVertices;
        continue;
      }

      assignTypeColor(vertex.t);
      assignProperties(vertex);

      globalResultset.vertices.push(vertex);
      globalRenderedVerticesRID[rid] = true;
      ++renderedVertices;

      if (!knownTypes.has(vertex.t)) {
        knownTypes.add(vertex.t);
        newType = true;
      }
      const definition = { group: "nodes", data: createVertex(vertex), classes: graphTypeClass(vertex["t"]) };
      if (position != null) definition.position = { x: position.x, y: position.y };
      addedNodes.push(globalCy.add([definition])[0]);
      ++summary.addedVertices;
    }

    for (let i = 0; i < edges.length; ++i) {
      const edge = edges[i];

      // An edge is drawn only between two vertices that are on the canvas: Cytoscape throws otherwise
      if (globalCy.getElementById(edge.o).empty() || globalCy.getElementById(edge.i).empty()) {
        ++summary.orphanEdges;
        continue;
      }

      let key = null;
      if (edge.r != null) {
        if (globalCy.getElementById(edge.r).nonempty()) {
          ++summary.skippedEdges;
          continue;
        }
      } else {
        // No record id to look the edge up by: compare it with what is on the canvas by type, endpoints and properties
        if (edgeKeys == null) {
          edgeKeys = new Set();
          globalCy.edges().forEach(function (e) {
            edgeKeys.add(edgeIdentityKey(e.data("type"), e.data("source"), e.data("target"), e.data("properties")));
          });
        }
        key = edgeIdentityKey(edge.t, edge.o, edge.i, edge.p);
        if (edgeKeys.has(key)) {
          ++summary.skippedEdges;
          continue;
        }
      }

      assignTypeColor(edge.t);
      assignProperties(edge);

      if (!knownTypes.has(edge.t)) {
        knownTypes.add(edge.t);
        newType = true;
      }
      globalResultset.edges.push(edge);
      globalCy.add([{ group: "edges", data: createEdge(edge), classes: graphTypeClass(edge["t"]) }]);
      if (key != null) edgeKeys.add(key);
      ++globalTotalEdges;
      ++summary.addedEdges;
    }
  } finally {
    globalCy.endBatch();
  }

  summary.outcome = classifyAppendResult(summary);

  if (summary.addedVertices > 0 || summary.addedEdges > 0) {
    // Merge the rows not merged yet
    if (newResult.records != null && newResult.records.length > 0) {
      const known = new Set();
      for (let i = 0; i < globalResultset.records.length; ++i) known.add(recordIdentityKey(globalResultset.records[i]));

      for (let i = 0; i < newResult.records.length; ++i) {
        const key = recordIdentityKey(newResult.records[i]);
        if (known.has(key)) continue;
        known.add(key);
        globalResultset.records.push(newResult.records[i]);
      }
    }

    // The type style rules first, then the layout, which reads the sizes the rules give
    if (newType) applyGraphTypeStyles();
    graphFilterRun();
    if (addedNodes.length > 0 && position == null) layoutAddedNodes(globalCy.collection(addedNodes));
    setGraphStyles();
  }

  updateGraphStatus(null);
  return summary;
}

/**
 * Adds the missing part of a previewed shortest path (see graphPathDescribe() in studio-graph-functions.js) and
 * highlights the whole route. Returns { ok: true, vertices, edges } or { ok: false, error }; on { ok: false } the graph,
 * its maps and counters, the type styles and the selection are exactly as they were.
 *
 * What is missing is decided here, from the canvas as it is NOW, not from what the preview showed: the preview may be
 * older than an edit. Before anything is touched the edges' endpoints and globalGraphMaxResult are checked again. An
 * endpoint that was chosen by name and is not on the canvas is added like any other missing vertex. The new vertices
 * are positioned along the line between the endpoints when both are loaded, otherwise in a row from the one that is
 * (or around the middle of the view when neither is); no layout runs, so nothing that is loaded or pinned moves. They
 * are added with the edges in one batch, and only after the canvas accepted them are
 * the result arrays, the RID map and the counts published.
 */
function commitPathPreview(preview) {
  if (globalCy == null || globalResultset == null || preview == null || !Array.isArray(preview.steps)) return { ok: false, error: "There is no graph to add the path to" };

  const onCanvas = function (rid) {
    return globalCy.getElementById(rid).nonempty();
  };
  const endpointWasMissing = !onCanvas(preview.source) || !onCanvas(preview.target);

  const missingVertices = [];
  const missingEdges = [];
  const incoming = {};
  let hops = 0;
  let vertexIndex = 0;
  for (let i = 0; i < preview.steps.length; i++) {
    const step = preview.steps[i];
    if (step.kind === "vertex") {
      if (!onCanvas(step.rid)) {
        if (step.vertex == null) return { ok: false, error: "A vertex of the path was not returned by the database" };
        missingVertices.push({ vertex: step.vertex, index: vertexIndex });
        incoming[step.rid] = true;
      }
      vertexIndex++;
    } else {
      hops++;
      if (globalCy.getElementById(step.rid).empty()) {
        if (step.edge == null) return { ok: false, error: "An edge of the path was not returned by the database" };
        missingEdges.push(step.edge);
      }
    }
  }
  for (let i = 0; i < missingEdges.length; i++) {
    const hop = missingEdges[i];
    if (!(onCanvas(hop.o) || incoming[hop.o]) || !(onCanvas(hop.i) || incoming[hop.i]))
      return { ok: false, error: "An edge of the path has an endpoint that is neither on the canvas nor part of the path" };
  }
  if (globalGraphMaxResult > 0 && Object.keys(globalRenderedVerticesRID).length + missingVertices.length > globalGraphMaxResult)
    return { ok: false, error: "Adding " + missingVertices.length + (missingVertices.length === 1 ? " vertex" : " vertices") + " would pass the limit of " + globalGraphMaxResult + " on the canvas" };

  // What a failure has to put back. The style table and the property table are registered into while the definitions
  // are built, so they are part of it.
  const stylesBefore = JSON.stringify(globalGraphSettings.types);
  const propertiesBefore = JSON.stringify(globalGraphPropertiesPerType);
  const colorBefore = globalLastColorIndex;
  const totalEdgesBefore = globalTotalEdges;
  const verticesBefore = globalResultset.vertices.length;
  const edgesBefore = globalResultset.edges.length;
  const selectedBefore = globalCy.elements(":selected").map(function (ele) {
    return ele.id();
  });
  const added = [];

  try {
    const sourceNode = globalCy.getElementById(preview.source);
    const targetNode = globalCy.getElementById(preview.target);
    const bothLoaded = sourceNode.nonempty() && targetNode.nonempty();
    const spacing = (globalGraphSettings.nodeSize || 25) * 3;
    const extent = globalCy.extent();
    // Where the row of new vertices starts when an endpoint is not loaded: the one that is, else the middle of the view
    const anchor = sourceNode.nonempty()
      ? { x: sourceNode.position().x, y: sourceNode.position().y, index: 0 }
      : targetNode.nonempty()
        ? { x: targetNode.position().x, y: targetNode.position().y, index: hops }
        : { x: (extent.x1 + extent.x2) / 2, y: (extent.y1 + extent.y2) / 2, index: hops / 2 };
    const from = bothLoaded ? sourceNode.position() : anchor;
    const to = bothLoaded ? targetNode.position() : anchor;
    const length = Math.hypot(to.x - from.x, to.y - from.y);
    const taken = bothLoaded
      ? []
      : globalCy.nodes().map(function (n) {
          return n.position();
        });

    const nodes = [];
    for (let i = 0; i < missingVertices.length; i++) {
      const vertex = missingVertices[i].vertex;
      // Evenly along the line from one endpoint to the other; with both endpoints on one spot, in a row from it
      const t = missingVertices[i].index / hops;
      let position;
      if (!bothLoaded) {
        // A row from the anchor, one step per hop, clear of what is already there
        position = graphFinderFreePosition({ x: anchor.x + (missingVertices[i].index - anchor.index) * spacing, y: anchor.y }, taken, spacing);
        taken.push(position);
      } else if (length < 1) position = { x: from.x + spacing * missingVertices[i].index, y: from.y };
      else position = { x: from.x + (to.x - from.x) * t, y: from.y + (to.y - from.y) * t };
      assignTypeColor(vertex.t);
      assignProperties(vertex);
      nodes.push({ group: "nodes", data: createVertex(vertex), classes: graphTypeClass(vertex["t"]), position: position });
    }
    const connections = [];
    for (let i = 0; i < missingEdges.length; i++) {
      assignTypeColor(missingEdges[i].t);
      assignProperties(missingEdges[i]);
      connections.push({ group: "edges", data: createEdge(missingEdges[i]), classes: graphTypeClass(missingEdges[i]["t"]) });
    }

    graphOperationInBatch(function () {
      // Nothing stays selected while the route is added: a lone selected vertex would open its record editor when the batch ends
      globalCy.elements(":selected").unselect();
      for (let i = 0; i < nodes.length; i++) {
        globalCy.add(nodes[i]);
        added.push(nodes[i].data.id);
      }
      for (let i = 0; i < connections.length; i++) {
        globalCy.add(connections[i]);
        added.push(connections[i].data.id);
      }

      // The styles of any new type, as loadNodeNeighbors() refreshes them, but with no layout: nothing moves
      const typeStyles = assignStyles();
      for (const i in typeStyles) globalCy.style().selector(typeStyles[i].selector).style(typeStyles[i].style);
      setGraphStyles();
    });
  } catch (e) {
    graphOperationInBatch(function () {
      for (let i = 0; i < added.length; i++) globalCy.getElementById(added[i]).remove();
      globalCy.elements(":selected").unselect();
      for (let i = 0; i < selectedBefore.length; i++) globalCy.getElementById(selectedBefore[i]).select();
    });
    for (const type in globalGraphSettings.types) delete globalGraphSettings.types[type];
    Object.assign(globalGraphSettings.types, JSON.parse(stylesBefore));
    for (const type in globalGraphPropertiesPerType) delete globalGraphPropertiesPerType[type];
    Object.assign(globalGraphPropertiesPerType, JSON.parse(propertiesBefore));
    globalLastColorIndex = colorBefore;
    globalResultset.vertices.length = verticesBefore;
    globalResultset.edges.length = edgesBefore;
    globalTotalEdges = totalEdgesBefore;
    saveGraphTypeStyles();
    return { ok: false, error: e != null && e.message ? e.message : String(e) };
  }

  // The canvas accepted everything: publish
  for (let i = 0; i < missingVertices.length; i++) {
    globalResultset.vertices.push(missingVertices[i].vertex);
    globalRenderedVerticesRID[missingVertices[i].vertex.r] = true;
  }
  for (let i = 0; i < missingEdges.length; i++) {
    globalResultset.edges.push(missingEdges[i]);
    ++globalTotalEdges;
  }

  // Highlight the whole route: select it, and nothing else. One collection, selected at once: the edge handler of the graph
  // opens the record editor when exactly one edge is selected at the time it hears of it, which a loop would cause.
  graphOperationInBatch(function () {
    let route = globalCy.collection();
    for (let i = 0; i < preview.steps.length; i++) route = route.union(globalCy.getElementById(preview.steps[i].rid));
    globalCy.elements(":selected").unselect();
    route.select();
  });

  // An endpoint that was not on the canvas may be out of view: show the route
  if (endpointWasMissing) globalCy.fit(globalCy.elements(":selected"), 80);

  updateGraphStatus(null);
  return { ok: true, vertices: missingVertices.length, edges: missingEdges.length };
}

function initGraph() {
  setGraphStyles();

  globalCy.cxtmenu({
    selector: "node",
    menuRadius: function (ele) {
      return 50;
    },
    adaptativeNodeSpotlightRadius: true,
    openMenuEvents: "taphold",
    commands: [
      {
        content: '<span class="fa fa-eye-slash fa-2x"></span>',
        select: function (ele) {
          removeGraphElement(ele);
        },
      },
      {
        content: '<span class="fa fa-project-diagram fa-2x"></span>',
        select: function (ele) {
          loadNodeNeighbors("both", ele.data("id"));
        },
      },
      {
        content: '<span class="fa fa-arrow-circle-right fa-2x"></span>',
        select: function (ele) {
          loadNodeNeighbors("out", ele.data("id"));
        },
      },
      {
        content: '<span class="fa fa-arrow-circle-left fa-2x"></span>',
        select: function (ele) {
          loadNodeNeighbors("in", ele.data("id"));
        },
      },
      {
        // Expand a chosen subset instead of everything (issue #7847). The three commands above are the whole
        // neighbourhood at once, which on a node with thousands of edges buries the graph it was meant to show.
        content: '<span class="fa fa-filter fa-2x"></span>',
        select: function (ele) {
          expandNodePrompt(ele.data("id"));
        },
      },
    ],
  });

  globalCy.cxtmenu({
    selector: "edge",
    adaptativeNodeSpotlightRadius: false,
    commands: [
      {
        content: '<span class="fa fa-eye-slash fa-2x"></span>',
        select: function (ele) {
          removeGraphElement(ele);
        },
      },
    ],
  });

  globalCy.on("select", "node", function (event) {
    event.target.connectedEdges().addClass(GRAPH_EDGE_FOCUS_CLASS); // A TOUCH SCREEN HAS NO HOVER: A TAP LABELS THE EDGES
    displaySelectedNode();
  });

  globalCy.on("unselect", "node", function (event) {
    event.target.connectedEdges().removeClass(GRAPH_EDGE_FOCUS_CLASS);
  });

  globalCy.on("select", "edge", function (event) {
    displaySelectedEdge();
  });

  splitViewAttachGraph();

  // Show full label tooltip on hover for truncated labels
  let tooltipEl = null;
  globalCy.on("mouseover", "node", function (event) {
    let node = event.target;
    node.connectedEdges().addClass(GRAPH_EDGE_FOCUS_CLASS);
    let fullLabel = node.data("fullLabel");
    let label = node.data("label");
    if (fullLabel && fullLabel !== label) {
      if (!tooltipEl) {
        tooltipEl = document.createElement("div");
        tooltipEl.style.cssText = "position:absolute;background:#333;color:#fff;padding:4px 8px;border-radius:4px;font-size:12px;max-width:400px;word-wrap:break-word;pointer-events:none;z-index:10000;";
        document.body.appendChild(tooltipEl);
      }
      tooltipEl.textContent = fullLabel;
      let pos = node.renderedPosition();
      let container = globalCy.container().getBoundingClientRect();
      tooltipEl.style.left = (container.left + pos.x + 10) + "px";
      tooltipEl.style.top = (container.top + pos.y - 30) + "px";
      tooltipEl.style.display = "block";
    }
  });
  globalCy.on("mouseout", "node", function (event) {
    if (!event.target.selected()) event.target.connectedEdges().removeClass(GRAPH_EDGE_FOCUS_CLASS);
    if (tooltipEl) tooltipEl.style.display = "none";
  });

  graphSyncDerived();
  globalCy.on("add remove", "edge", graphScheduleSync);

  physicsAttach();
  globalCy.layout(globalLayout).run();
}

/** The colours the graph draws its text with, taken from the page theme: see graphRefreshTheme. */
var globalGraphTheme = { background: "#ffffff", label: "#222222" };

/** Colour name or notation -> [r, g, b], as parsed by graphResolveColor. A name never changes, so it is parsed once. */
var globalGraphColorCache = {};

/** The graph the pending graphScheduleSync belongs to, and its timer. One timer for any number of events. */
var globalGraphSyncTimer = null;

/** True when a graph of this many edges shows no edge label until an edge is selected or an end of it is hovered. */
function graphEdgeLabelsHidden(edgeCount) {
  return edgeCount > GRAPH_EDGE_LABELS_MAX;
}

/**
 * The diameter of a node that sits among `degree` edges of the graph on screen. It follows the degree (a hub is
 * bigger than a leaf) and never the label: the label is drawn next to the node (see graphDefaultLabelPosition), so a
 * long label cannot inflate the circle, push its neighbours away and turn the graph into a heap of overlapping bubbles.
 * The degree is the one ON SCREEN: a node with 5,000 edges of which one is displayed is a leaf here.
 */
function graphNodeSize(degree, nodeSize) {
  let growth = GRAPH_NODE_GROWTH_PER_DOUBLING * Math.log2(1 + Math.max(0, Number(degree) || 0));
  return Math.round(nodeSize * (1 + Math.min(GRAPH_NODE_MAX_GROWTH, growth)));
}

/** The diameter a label drawn INSIDE its node needs (a type whose label position is "center"): 6 px a character. */
function graphInsideLabelSize(labelLength, nodeSize) {
  return Math.min(nodeSize + 6 * labelLength, nodeSize * 8);
}

/** True when the label of this vertex type is drawn on the node, because the user put it at "center". */
function graphLabelIsInside(type) {
  let position = getOrCreateStyleTypeAttrib(type, "labelPosition");
  if (position == null) position = getOrCreateStyleTypeAttrib(type, "icon") != null ? "bottom center" : graphDefaultLabelPosition("v");
  return position.split(" ")[0] == "center";
}

/**
 * The diameter of a vertex. A size the user set for the type wins, so physics spaces the node by what is drawn; a
 * label the user put inside the node makes room for itself, as it always did.
 */
function graphVertexSize(type, label, degree) {
  let shapeSize = Number(getOrCreateStyleTypeAttrib(type, "shapeSize"));
  if (shapeSize > 0) return shapeSize;

  let nodeSize = globalGraphSettings.nodeSize || 25;
  let size = graphNodeSize(degree, nodeSize);
  if (label.length > 0 && graphLabelIsInside(type)) size = Math.max(size, graphInsideLabelSize(label.length, nodeSize));
  return size;
}

/** Where the label of a type sits when the type has no explicit setting: under a vertex, in the middle of an edge. */
function graphDefaultLabelPosition(element) {
  return element == "v" ? "bottom center" : "center center";
}

/** Edge labels and node sizes follow the edges of the graph on screen: brought up to date after the edges change. */
function graphSyncDerived() {
  if (globalCy == null) return;

  let edges = globalCy.edges();
  edges.toggleClass(GRAPH_EDGE_LABEL_HIDDEN_CLASS, graphEdgeLabelsHidden(edges.length));
  globalCy.nodes().forEach(function (node) {
    node.data("size", graphVertexSize(node.data("type"), node.data("label") || "", node.degree(false)));
  });
}

/** graphSyncDerived once, after the burst of 'add'/'remove' events of a single change: 500 new edges, one pass. */
function graphScheduleSync() {
  let cy = globalCy;
  clearTimeout(globalGraphSyncTimer);
  globalGraphSyncTimer = setTimeout(function () {
    globalGraphSyncTimer = null;
    if (cy === globalCy) graphSyncDerived();
  }, 0);
}

/** The first opaque background colour behind the graph, as the browser reports it. */
function graphBackgroundColor() {
  for (let el = document.getElementById("graph"); el != null; el = el.parentElement) {
    let color = getComputedStyle(el).backgroundColor;
    if (color && color !== "transparent" && !/rgba\(.*,\s*0\)$/.test(color)) return color;
  }
  return "#ffffff";
}

/** "rgb(r, g, b)", "rgba(...)", "#rgb" or "#rrggbb" -> [r, g, b]; null for anything else. */
function graphParseColor(text) {
  let s = String(text).trim();
  let m = /^rgba?\(\s*(\d+)[,\s]+(\d+)[,\s]+(\d+)/.exec(s);
  if (m != null) return [Number(m[1]), Number(m[2]), Number(m[3])];

  m = /^#([0-9a-f]{3}|[0-9a-f]{6})$/i.exec(s);
  if (m == null) return null;
  let hex = m[1].length == 3 ? m[1].replace(/./g, "$&$&") : m[1];
  return [parseInt(hex.substr(0, 2), 16), parseInt(hex.substr(2, 2), 16), parseInt(hex.substr(4, 2), 16)];
}

/** The WCAG relative luminance of an [r, g, b] colour: 0 is black, 1 is white. */
function graphRelativeLuminance(rgb) {
  let linear = rgb.map(function (value) {
    let c = value / 255;
    return c <= 0.03928 ? c / 12.92 : Math.pow((c + 0.055) / 1.055, 2.4);
  });
  return 0.2126 * linear[0] + 0.7152 * linear[1] + 0.0722 * linear[2];
}

/** The WCAG contrast ratio of two [r, g, b] colours: 1 for the same colour, 21 for black on white. */
function graphContrastRatio(a, b) {
  let la = graphRelativeLuminance(a);
  let lb = graphRelativeLuminance(b);
  return (Math.max(la, lb) + 0.05) / (Math.min(la, lb) + 0.05);
}

/** The label colour (light or dark grey) that reads better on the given background. */
function graphContrastColor(background) {
  let rgb = graphParseColor(background);
  if (rgb == null) return "#222222";
  return graphContrastRatio(rgb, [230, 230, 230]) > graphContrastRatio(rgb, [34, 34, 34]) ? "#e6e6e6" : "#222222";
}

/** Colour name or notation -> [r, g, b], or null when the browser does not know it. */
function graphResolveColor(color) {
  if (!(color in globalGraphColorCache)) {
    let parsed = graphParseColor(color);
    if (parsed == null) {
      let context = document.createElement("canvas").getContext("2d");
      context.fillStyle = "#000000";
      context.fillStyle = color;
      parsed = graphParseColor(context.fillStyle);
    }
    globalGraphColorCache[color] = parsed;
  }
  return globalGraphColorCache[color];
}

/** The colour a label next to its node is drawn in: the type's own colour if it reads on the background, else the theme's. */
function graphReadableLabelColor(color) {
  let rgb = graphResolveColor(color);
  let background = graphParseColor(globalGraphTheme.background);
  if (rgb != null && background != null && graphContrastRatio(rgb, background) >= GRAPH_LABEL_MIN_CONTRAST) return color;
  return globalGraphTheme.label;
}

/** Reads the page theme, and repaints a graph that is on screen: the labels and their halos follow a theme switch. */
function graphRefreshTheme() {
  globalGraphTheme.background = graphBackgroundColor();
  globalGraphTheme.label = graphContrastColor(globalGraphTheme.background);
  if (globalCy != null && !globalCy.destroyed()) globalCy.style().update();
}

function createVertex(vertex) {
  let type = vertex["t"];

  getOrCreateStyleTypeAttrib(type, "element", "v");

  let label = resolveLabel(type, vertex["p"]);
  let fullLabel = resolveFullLabel(type, vertex["p"]);

  let size = graphVertexSize(type, label, 0); // THE DEGREE IS UNKNOWN UNTIL THE EDGES ARE ON THE GRAPH: graphSyncDerived

  return { id: vertex["r"], label: label, fullLabel: fullLabel, size: size, type: type, weight: vertex["i"] + vertex["o"], properties: vertex["p"] };
}

function createEdge(edge) {
  let type = edge["t"];

  getOrCreateStyleTypeAttrib(type, "element", "e");

  let label = resolveLabel(type, edge["p"]);

  return { id: edge["r"], label: label, type: type, source: edge["o"], target: edge["i"], properties: edge["p"] };
}

// What a vertex is labelled with when nobody chose: the first of these properties that holds text. "@auto" is that rule,
// "@none" is no label at all, "@type" the type's name, anything else a property name.
var GRAPH_LABEL_AUTO = "@auto";
var GRAPH_LABEL_NONE = "@none";
var GRAPH_LABEL_AUTO_PROPERTIES = ["name", "title", "label"];

/**
 * The default label setting as it is stored: a missing value or "" (what every earlier Studio wrote the first time any
 * graph setting was saved, as it was the only default) means automatic, so existing users get labels too. Choosing "(none)"
 * is "@none".
 */
function graphDefaultLabelSetting(stored) {
  return stored == null || stored === "" ? GRAPH_LABEL_AUTO : stored;
}

/**
 * The label setting in force for a type: its own choice when it has one (a stored "" is an old explicit "(none)"),
 * else the default. The automatic default labels vertices only: an edge's label stays empty until a type asks for one.
 */
function graphLabelSetting(typeSetting, defaultSetting, element) {
  if (typeSetting != null) return typeSetting === "" ? GRAPH_LABEL_NONE : typeSetting;
  const fallback = graphDefaultLabelSetting(defaultSetting);
  return fallback === GRAPH_LABEL_AUTO && element === "e" ? GRAPH_LABEL_NONE : fallback;
}

/** The property to label an element with, "@type", or "" for no label. */
function graphLabelProperty(setting, properties) {
  if (setting === GRAPH_LABEL_NONE) return "";
  if (setting !== GRAPH_LABEL_AUTO) return setting == null ? "" : setting;
  for (let i = 0; i < GRAPH_LABEL_AUTO_PROPERTIES.length; i++) {
    const value = properties != null ? properties[GRAPH_LABEL_AUTO_PROPERTIES[i]] : null;
    if (typeof value === "string" && value !== "") return GRAPH_LABEL_AUTO_PROPERTIES[i];
  }
  return "";
}

function resolveLabel(type, properties) {
  let labelProp = graphLabelProperty(
    graphLabelSetting(getOrCreateStyleTypeAttrib(type, "labelText"), globalGraphSettings.defaultLabel, getOrCreateStyleTypeAttrib(type, "element")),
    properties
  );

  if (labelProp == "@type") return type;
  if (labelProp.length == 0) return "";

  let label = properties[labelProp];
  if (label == null) return "";

  label = String(label);
  let maxLen = globalGraphSettings.maxLabelLength || 45;
  if (maxLen > 0 && label.length > maxLen)
    label = label.substring(0, maxLen) + "...";
  return label;
}

function resolveFullLabel(type, properties) {
  let labelProp = graphLabelProperty(
    graphLabelSetting(getOrCreateStyleTypeAttrib(type, "labelText"), globalGraphSettings.defaultLabel, getOrCreateStyleTypeAttrib(type, "element")),
    properties
  );

  if (labelProp == "@type") return type;
  if (labelProp.length == 0) return "";

  let label = properties[labelProp];
  return label != null ? String(label) : "";
}

function updateLabelsForType(type) {
  if (globalCy == null) return;

  let isEdge = getOrCreateStyleTypeAttrib(type, "element") === "e";

  globalCy.elements("." + graphTypeClass(type)).forEach(function (ele) {
    let props = ele.data("properties");
    let label = resolveLabel(type, props || {});
    let fullLabel = resolveFullLabel(type, props || {});
    ele.data("label", label);
    ele.data("fullLabel", fullLabel);
    if (!isEdge) ele.data("size", graphVertexSize(type, label, ele.degree(false)));
  });
}

function assignTypeColor(type) {
  // Preserve any color already set (either default or user override).
  if (getOrCreateStyleTypeAttrib(type, "shapeColor") != null) return;

  let sidebarColor = typeof globalSidebarTypeColors !== "undefined" ? ownProperty(globalSidebarTypeColors, type) : null;
  if (sidebarColor != null) {
    getOrCreateStyleTypeAttrib(type, "shapeColor", sidebarColor);
    if (getOrCreateStyleTypeAttrib(type, "labelColor") == null)
      getOrCreateStyleTypeAttrib(type, "labelColor", "white");
  } else {
    if (globalLastColorIndex >= globalBgColors.length) globalLastColorIndex = 0;
    getOrCreateStyleTypeAttrib(type, "labelColor", globalFgColors[globalLastColorIndex]);
    getOrCreateStyleTypeAttrib(type, "shapeColor", globalBgColors[globalLastColorIndex]);
    ++globalLastColorIndex;
  }
}

function assignProperties(element) {
  let type = element["t"];
  let properties = ownProperty(globalGraphPropertiesPerType, type);
  if (properties == null) {
    properties = {};
    globalGraphPropertiesPerType[type] = properties;
  }

  for (let p in element.p) properties[p] = true;
}

function assignStyles(styles) {
  if (styles == null) styles = [];

  for (let type in globalGraphSettings.types) {
    let element = getOrCreateStyleTypeAttrib(type, "element");

    let labelColor = getOrCreateStyleTypeAttrib(type, "labelColor");
    if (labelColor == null) labelColor = "black";

    let borderColor = getOrCreateStyleTypeAttrib(type, "borderColor");
    if (borderColor == null) borderColor = "gray";

    let shapeColor = getOrCreateStyleTypeAttrib(type, "shapeColor");
    let icon = getOrCreateStyleTypeAttrib(type, "icon");

    let shapeSize = getOrCreateStyleTypeAttrib(type, "shapeSize");
    if (shapeSize == null) shapeSize = element == "v" ? "data(size)" : 1;

    let labelSize = getOrCreateStyleTypeAttrib(type, "labelSize");
    if (labelSize == null) labelSize = 0.7;

    let style = {
      selector: "." + graphTypeClass(type),
      style: {
        width: shapeSize,
        height: shapeSize,
        color: labelColor,
        "background-color": shapeColor,
        "font-size": labelSize + "em",
        "z-index": element == "v" ? 2 : 1,
      },
    };

    if (element == "e") {
      style.style["line-color"] = shapeColor;
      style.style["target-arrow-color"] = shapeColor;
      style.style["color"] = shapeColor;
    }

    let labelPosition = getOrCreateStyleTypeAttrib(type, "labelPosition");
    let borderSize = getOrCreateStyleTypeAttrib(type, "borderSize");
    let labelOutside = false;

    if (icon != null) {
      if (labelPosition == null) {
        labelPosition = "bottom center";
        getOrCreateStyleTypeAttrib(type, "labelPosition", labelPosition);
      }
      labelPosition = labelPosition.split(" ");

      if (borderSize == null) borderSize = 0;

      style.style["background-opacity"] = 0;
      style.style["text-max-width"] = 200;
    } else {
      if (labelPosition == null) labelPosition = graphDefaultLabelPosition(element);
      labelPosition = labelPosition.split(" ");
      labelOutside = element == "v" && labelPosition[0] != "center";

      if (borderSize == null) borderSize = 1;

      style.style["text-max-width"] = labelOutside ? GRAPH_OUTSIDE_LABEL_WIDTH : "data(size)";
    }

    if (labelOutside) {
      // THE COLOUR THE TYPE HAS KEEPS ITS PLACE WHERE IT READS ON THE BACKGROUND (THE USER'S CHOICE, A DARK COLOUR ON A
      // LIGHT THEME); THE ONE THAT DOES NOT (THE WHITE THAT WAS CHOSEN FOR THE FILL OF THE CIRCLE) GIVES WAY TO THE THEME'S
      style.style["color"] = function () {
        return graphReadableLabelColor(labelColor);
      };
      style.style["text-wrap"] = "ellipsis";
      style.style["text-margin-y"] = labelPosition[0] == "top" ? -4 : 4;
      style.style["text-outline-color"] = function () {
        return globalGraphTheme.background;
      };
      style.style["text-outline-width"] = 2;
    }

    style.style["border-color"] = borderColor;
    style.style["border-width"] = borderSize;
    style.style["text-valign"] = labelPosition[0];
    style.style["text-halign"] = labelPosition[1];

    styles.push(style);
    styles.push({
      selector: "." + graphTypeClass(type) + ":selected",
      style: {
        "border-color": "red",
        "border-width": 5,
      },
    });
  }

  return styles;
}

function setGraphStyles() {
  let nodeHtmlStyles = [];
  for (let type in globalGraphSettings.types) {
    let iconColor = getOrCreateStyleTypeAttrib(type, "iconColor");
    if (iconColor == null) iconColor = "black";

    let icon = getOrCreateStyleTypeAttrib(type, "icon");
    if (icon != null) {
      let iconSize = getOrCreateStyleTypeAttrib(type, "iconSize");
      if (iconSize == null) iconSize = 2;

      let iconPosition = getOrCreateStyleTypeAttrib(type, "iconPosition");
      if (iconPosition == null) iconPosition = "center center";
      iconPosition = iconPosition.split(" ");

      nodeHtmlStyles.push({
        query: "." + graphTypeClass(type),
        valign: iconPosition[0],
        halign: iconPosition[1],
        valignBox: "center",
        tpl: function (data) {
          return "<span style='font-size: " + iconSize + "em; color: " + iconColor + "'><i class='" + icon + "'></i></span>";
        },
      });
    }
  }
  globalCy.nodeHtmlLabel(nodeHtmlStyles);
}

function toggleWorkareaFullscreen() {
  let root = document.getElementById("tab-query");
  if (root == null) return;

  let active = root.classList.toggle("workarea-fullscreen");

  document.querySelectorAll(".fullscreen-toggle-btn").forEach(function (btn) {
    btn.title = active ? "Exit fullscreen" : "Maximize";
  });

  setTimeout(function () {
    if (globalCy != null) {
      globalCy.resize();
      globalCy.fit(undefined, 30);
    }
    if (window.jQuery && $.fn.dataTable && $.fn.dataTable.isDataTable("#result")) {
      try { $("#result").DataTable().columns.adjust(); } catch (e) { /* ignore */ }
    }
  }, 50);
}

function removeGraphElement(ele) {
  if (ele == null) return;

  globalCy.remove(ele);

  // Handle both single elements and collections
  let elements;
  if (ele.length !== undefined) {
    // It's a collection (like globalSelected from Cytoscape)
    elements = ele;
  } else {
    // It's a single element
    elements = [ele];
  }

  try {
    for (let i = 0; i < elements.length; i++) {
      let element = elements[i];

      // Skip if not a valid Cytoscape element
      if (!element || typeof element.data !== 'function') continue;

      let rid = element.data().id;

      arrayRemoveAll(globalResultset.vertices, (row) => row.r == rid);
      let edgeRemoved = arrayRemoveAll(globalResultset.edges, (row) => row.r == rid || row.i == rid || row.o == rid);
      globalTotalEdges -= edgeRemoved.length;
      delete globalRenderedVerticesRID[rid];
    }
  } finally {
    updateGraphStatus();
  }
}

/**
 * A RID as it can be embedded in a SQL statement, or null when it is not one. The one of a linked database has a third number (#15819).
 *
 * Every RID these builders receive comes from a Cytoscape node this Studio rendered from a server answer, so it
 * is already well formed - the check is here because the alternative to validating is concatenating whatever
 * reached the node data into a command, and a validated shape costs nothing on a path that runs once per click.
 */
function sqlRid(rid) {
  return typeof rid === "string" && /^#\d+:\d+(:\d+)?$/.test(rid) ? rid : null;
}

/**
 * The command that counts this node's edges per type in one direction, so the expansion picker can show how big
 * each choice is BEFORE it is made (issue #7847).
 *
 * Aggregated on the server on purpose: the whole point is not to pull a supernode's edges down in order to find
 * out how many there are.
 */
function edgeTypeCountsCommand(direction, rid) {
  const safeRid = sqlRid(rid);
  if (safeRid === null) return null;
  return "select @type as type, count(*) as total from (select expand( " + direction + "E() ) from " + safeRid + ") group by @type";
}

/**
 * The expansion itself: every edge of this node in `direction`, or only those of the chosen types, with an
 * optional ceiling.
 *
 * The type names travel as named PARAMETERS rather than as quoted literals. A type name is free-form - it can
 * contain a quote - and the escaping convention for a SQL string literal here is backslash rather than doubling,
 * which is exactly the kind of detail a builder gets wrong once and then carries. A parameter has no convention
 * to get wrong. The limit cannot be one (it is not an expression position), so it is coerced to a positive
 * integer and omitted when it is not one.
 *
 * Returns { command, params } or null when the RID is not one.
 */
function neighborExpansionCommand(direction, rid, edgeTypes, limit) {
  const safeRid = sqlRid(rid);
  if (safeRid === null) return null;

  const params = {};
  let args = "";
  const types = Array.isArray(edgeTypes) ? edgeTypes : [];
  for (let i = 0; i < types.length; i++) {
    const name = "t" + i;
    params[name] = types[i];
    args += (i > 0 ? ", " : "") + ":" + name;
  }

  let command = "select expand( " + direction + "E(" + args + ") ) from " + safeRid;

  const ceiling = parseInt(limit, 10);
  if (ceiling > 0) command += " limit " + ceiling;

  return { command: command, params: params };
}

/**
 * Adds a node's neighbours to the graph.
 *
 * @param direction "out", "in" or "both"
 * @param rid       the node to expand
 * @param edgeTypes optional array of edge type names; empty or absent means every type
 * @param limit     optional ceiling on the number of edges fetched
 */
function loadNodeNeighbors(direction, rid, edgeTypes, limit) {
  let database = getCurrentDatabase();

  const expansion = neighborExpansionCommand(direction, rid, edgeTypes, limit);
  if (expansion === null) {
    globalNotify("Error", "Cannot expand '" + String(rid) + "': not a record id", "danger");
    return;
  }

  $("#executeSpinner").show();

  let beginTime = new Date();

  // The canvas this expansion was asked from: the answer is added to that canvas or to none, never to whatever
  // another query tab put on the page since
  const canvas = globalCy;

  jQuery
    .ajax({
      type: "POST",
      url: "api/v1/command/" + encodeDatabaseName(database),
      data: JSON.stringify({
        language: "sql",
        command: expansion.command,
        params: expansion.params,
        serializer: "studio",
      }),
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      if (globalCy !== canvas) {
        globalNotify("Expand", "The neighbours of " + String(rid) + " arrived after the canvas they were asked for was left, and were not added.", "warning");
        return;
      }
      globalCy.startBatch();

      let reachedMax = false;
      for (let i in data.result.vertices) {
        let vertex = data.result.vertices[i];

        // Already on the canvas. Cytoscape THROWS on a second element with the same id, and the throw would
        // escape before endBatch(), leaving the graph wedged mid-batch. Overlapping expansions used to be an
        // edge case; with the relationship picker, expanding one type and then another from the same node is
        // the ordinary way to use it, so the two expansions share their endpoints by construction (#7939
        // review). Checked before the ceiling so a re-expansion cannot be counted against it.
        if (globalRenderedVerticesRID[vertex.r]) continue;

        if (Object.keys(globalRenderedVerticesRID).length >= globalGraphMaxResult) {
          reachedMax = true;
          break;
        }

        assignTypeColor(vertex.t);
        assignProperties(vertex);

        globalResultset.vertices.push(vertex);

        globalCy.add([
          {
            group: "nodes",
            data: createVertex(vertex),
            classes: graphTypeClass(vertex["t"]),
          },
        ]);

        globalRenderedVerticesRID[vertex.r] = true;
      }

      for (let i in data.result.edges) {
        let edge = data.result.edges[i];

        if (!globalRenderedVerticesRID[edge.i] || !globalRenderedVerticesRID[edge.o]) continue;
        // Same duplicate-id throw as the vertices above, and reached the same way: a self-loop, or a second
        // expansion of a node whose edge is already drawn.
        if (globalCy.getElementById(edge.r).nonempty()) continue;

        assignTypeColor(edge.t);
        assignProperties(edge);

        globalResultset.edges.push(edge);
        globalCy.add([
          {
            group: "edges",
            data: createEdge(edge),
            classes: graphTypeClass(edge["t"]),
          },
        ]);

        ++globalTotalEdges;
      }

      let typeStyles = assignStyles();
      for (i in typeStyles) {
        let s = typeStyles[i];
        globalCy.style().selector(s.selector).style(s.style);
      }

      setGraphStyles();
      graphFilterRun();

      globalCy.makeLayout(globalLayout).run();

      globalCy.endBatch();

      let warning = null;
      if (reachedMax) {
        warning = "Returned more than " + globalGraphMaxResult + " items, partial results will be returned. Consider setting a limit in the query.";
        globalNotify("Warning", warning, "warning");
      }

      updateGraphStatus(warning);
    })
    .fail(function (jqXHR, textStatus, errorThrown) {
      globalNotifyError(jqXHR.responseText);
    })
    .always(function (data) {
      $("#executeSpinner").hide();
    });
}

/**
 * Turns the per-type count answer into rows the picker renders, biggest first.
 *
 * Biggest first because the reason the picker exists is a node with thousands of edges: the type that would
 * flood the canvas is the one the operator has to see, and it must not be the row they have to scroll to.
 */
function parseEdgeTypeCounts(data) {
  const rows = [];
  // Two shapes, because two serializers produce them. 'record' - what the count query asks for, it being an
  // aggregate and not a graph - answers a flat array in `result`. The 'studio' serializer every other call on
  // this page uses answers an OBJECT, {vertices, edges, records}, and puts a non-element row in `records`; a
  // reader that knew only the array shape found nothing there and the picker reported "no connections" for
  // every node (PR #7939 review). Both are read, so the parser survives the call site changing serializer.
  const payload = data && data.result ? data.result : [];
  const result = Array.isArray(payload) ? payload : Array.isArray(payload.records) ? payload.records : [];
  for (let i = 0; i < result.length; i++) {
    const type = result[i].type;
    if (type == null) continue;
    rows.push({ type: String(type), total: Number(result[i].total) || 0 });
  }
  rows.sort(function (a, b) {
    return b.total - a.total || a.type.localeCompare(b.type);
  });
  return rows;
}

/**
 * The word an operator reads for a direction. One source for it, because the picker names a direction in three
 * places - the row label, the timeout message, the tooltip - and a message built by concatenation produced
 * "ingoing" where the table beside it said "incoming" (PR #7939 review).
 */
function directionLabel(direction) {
  return direction === "in" ? "incoming" : "outgoing";
}

/** Groups the picker's checked rows back into one expansion per direction. */
function groupSelectedEdgeTypes(selected) {
  const grouped = { out: [], in: [] };
  for (let i = 0; i < selected.length; i++) {
    const choice = selected[i];
    if (grouped[choice.direction] && grouped[choice.direction].indexOf(choice.type) < 0)
      grouped[choice.direction].push(choice.type);
  }
  return grouped;
}

/**
 * Opens the expansion picker for a node (issue #7847).
 *
 * The three radial commands beside it expand the WHOLE neighbourhood, which on a node with many connections
 * produces the hairball the issue was reported with: the graph stops showing anything. This asks the server how
 * many edges of each type the node has - an aggregate, so a supernode's edges are not pulled down just to be
 * counted - and lets the operator expand only what they came for, with a ceiling.
 */
function expandNodePrompt(rid) {
  const safeRid = sqlRid(rid);
  if (safeRid === null) {
    globalNotify("Error", "Cannot expand '" + String(rid) + "': not a record id", "danger");
    return;
  }

  const database = getCurrentDatabase();
  // The canvas the picker was opened from: what is chosen is added to that canvas or to none
  const canvas = globalCy;
  const counts = { out: null, in: null };
  // Told apart from "answered, and the answer was no edges": both end up as an empty array, and the picker's
  // empty state says "this node has no connections", which contradicts the error toast that just fired. What
  // a failed direction means is that the connections are UNKNOWN, not that there are none (PR #7939 review).
  const failed = { out: false, in: false };

  $("#executeSpinner").show();

  // The picker opens only once BOTH directions have answered, so a request that never resolves would leave the
  // spinner up and the picker unopened, with nothing said. A hung socket has no answer of its own to wait for,
  // and jQuery sets no timeout by default; the ceiling is generous because the request is an aggregate over a
  // supernode's edges, and a timeout lands in the .fail arm below, which reports it and opens the picker on
  // whichever direction did answer (PR #7939 review).
  const COUNT_TIMEOUT_MS = 120000;

  ["out", "in"].forEach(function (direction) {
    jQuery
      .ajax({
        type: "POST",
        url: "api/v1/command/" + encodeDatabaseName(database),
        data: JSON.stringify({
          language: "sql",
          command: edgeTypeCountsCommand(direction, safeRid),
          // 'record', not the 'studio' serializer the expansions use: these rows are an aggregate, with no
          // element in them to expand into a graph document, and the flat array is what the counts are.
          serializer: "record",
        }),
        timeout: COUNT_TIMEOUT_MS,
        beforeSend: function (xhr) {
          xhr.setRequestHeader("Authorization", globalCredentials);
        },
      })
      .done(function (data) {
        counts[direction] = parseEdgeTypeCounts(data);
      })
      .fail(function (jqXHR, textStatus) {
        // One direction failing must not strand the picker: report it and carry on with the other, which is
        // still a usable answer.
        counts[direction] = [];
        failed[direction] = true;
        if (textStatus === "timeout")
          globalNotify("Error", "Counting the " + directionLabel(direction) + " relationships timed out", "danger");
        else
          globalNotifyError(jqXHR.responseText);
      })
      .always(function () {
        if (counts.out === null || counts.in === null) return;
        $("#executeSpinner").hide();
        // Nothing was learned in either direction. The two toasts have already said why; a picker reporting
        // "no connections" on top of them would be the one statement that is not true.
        if (failed.out && failed.in) return;
        showExpandNodeModal(safeRid, counts.out, counts.in, canvas);
      });
  });
}

/** The picker itself: one row per (direction, edge type) with its edge count, plus a ceiling. */
function showExpandNodeModal(rid, outRows, inRows, canvas) {
  if (outRows.length === 0 && inRows.length === 0) {
    globalNotify("Expand", "This node has no connections to expand", "info");
    return;
  }

  let rows = "";
  let total = 0;

  function appendRows(direction, list, arrow, label) {
    for (let i = 0; i < list.length; i++) {
      const row = list[i];
      total += row.total;
      rows +=
        '<tr><td style="width:2rem;">' +
        '<input class="form-check-input expand-edge-type" type="checkbox" checked ' +
        'data-direction="' + direction + '" data-type="' + escapeHtml(row.type) + '"></td>' +
        '<td style="width:6rem;" title="' + label + '">' + arrow + " " + label + "</td>" +
        "<td><b>" + escapeHtml(row.type) + "</b></td>" +
        '<td class="text-end">' + row.total + "</td></tr>";
    }
  }

  appendRows("out", outRows, '<i class="fa fa-arrow-right"></i>', directionLabel("out"));
  appendRows("in", inRows, '<i class="fa fa-arrow-left"></i>', directionLabel("in"));

  const html =
    '<div class="text-muted small mb-2">' +
    escapeHtml(rid) +
    " has <b>" +
    total +
    "</b> connection(s). Choose which ones to add to the graph.</div>" +
    '<div class="table-responsive" style="max-height:18rem; overflow-y:auto;">' +
    '<table class="table table-sm table-striped mb-0" id="expandNodeTable"><tbody>' +
    rows +
    "</tbody></table></div>" +
    '<div class="mt-3">' +
    '<label for="expandNodeLimit" class="form-label" style="font-size:0.85rem;">Max elements per direction</label>' +
    '<input type="number" min="1" class="form-control" id="expandNodeLimit" value="' +
    globalGraphMaxResult +
    '">' +
    "</div>";

  globalPrompt("Expand " + rid, html, "Expand", function () {
    const selected = [];
    $("#expandNodeTable input.expand-edge-type:checked").each(function () {
      // attr(), not data(): jQuery's data() coerces a data-* attribute that LOOKS like a literal, so an edge
      // type genuinely named "null", "true" or "42" would arrive as the value rather than as its name and the
      // expansion would ask for something that does not exist (PR #7939 review).
      selected.push({ direction: $(this).attr("data-direction"), type: $(this).attr("data-type") });
    });

    if (selected.length === 0) {
      globalNotify("Expand", "No relationship selected, nothing to add", "info");
      return;
    }

    // A non-positive ceiling means "no ceiling" to the command builder, which is what the three unfiltered
    // radial commands rely on - but a 0 TYPED INTO A FIELD LABELLED "max elements" means the opposite, and
    // silently expanding without a limit is the one reading the operator did not ask for. Refused here rather
    // than reinterpreted in the builder, so the builder's contract stays what the other callers need
    // (PR #7939 review).
    const limit = parseInt($("#expandNodeLimit").val(), 10);
    if (!(limit > 0)) {
      globalNotify("Expand", "Max elements must be at least 1", "info");
      return;
    }

    if (globalCy !== canvas) {
      globalNotify("Expand", "The canvas this was opened from is not the one showing, so nothing was added.", "warning");
      return;
    }

    const grouped = groupSelectedEdgeTypes(selected);

    // One request per direction rather than one per type: outE('A','B') is a single traversal, and the graph
    // then lays out both additions together instead of jumping once per type.
    if (grouped.out.length > 0) loadNodeNeighbors("out", rid, grouped.out, limit);
    if (grouped.in.length > 0) loadNodeNeighbors("in", rid, grouped.in, limit);
  });
}

function addNodeFromRecord(rid) {
  if (globalResultset == null) globalResultset = {};
  if (globalResultset.vertices == null) globalResultset.vertices = [];
  if (globalResultset.edges == null) globalResultset.edges = [];
  if (globalResultset.records == null) globalResultset.records = [];

  let vertex = null;
  for (let i in globalResultset.vertices) {
    let v = globalResultset.vertices[i];
    if (v.r == rid) {
      vertex = v;
      break;
    }
  }

  if (vertex == null) {
    // LOAD FROM THE DATABASE
    jQuery
      .ajax({
        type: "POST",
        url: "api/v1/command/" + encodeDatabaseName(getCurrentDatabase()),
        async: false,
        data: JSON.stringify({
          language: "sql",
          command: "select from " + rid,
          serializer: "graph",
        }),
        beforeSend: function (xhr) {
          xhr.setRequestHeader("Authorization", globalCredentials);
        },
      })
      .done(function (data) {
        vertex = data.result.vertices[0];
        globalResultset.vertices.push(vertex);
      });
  }

  if (globalCy != null) globalCy.elements("node:selected").unselect();
  else renderGraph();

  globalActivateTab("tab-graph");

  let node = globalCy.nodes("[id = '" + rid + "']")[0];

  node.select();

  globalCy.makeLayout(globalLayout).run();
}

function getOrCreateStyleTypeAttrib(type, attrib, value) {
  let style = ownProperty(globalGraphSettings.types, type);
  if (style == null) {
    style = {};
    globalGraphSettings.types[type] = style;
  }

  if (typeof value !== "undefined") {
    style[attrib] = value;
    saveGraphTypeStyles();
  }

  return style[attrib];
}

function saveGraphTypeStyles() {
  globalStorageSave("graphTypeStyles", JSON.stringify(globalGraphSettings.types));
}

function saveGraphGlobalSettings() {
  globalStorageSave("graphGlobalSettings", JSON.stringify(Object.assign({
    nodeSize: globalGraphSettings.nodeSize,
    defaultLabel: globalGraphSettings.defaultLabel,
    graphSpacing: globalGraphSettings.graphSpacing,
    cumulativeSelection: globalGraphSettings.cumulativeSelection,
    maxLabelLength: globalGraphSettings.maxLabelLength
  }, physicsSettings())));
}

function loadGraphTypeStyles() {
  var savedGlobal = globalStorageLoad("graphGlobalSettings", null);
  if (savedGlobal != null) {
    try {
      var parsed = JSON.parse(savedGlobal);
      if (parsed.nodeSize != null) globalGraphSettings.nodeSize = parsed.nodeSize;
      if (parsed.defaultLabel != null) globalGraphSettings.defaultLabel = parsed.defaultLabel;
      if (parsed.graphSpacing != null) globalGraphSettings.graphSpacing = parsed.graphSpacing;
      if (parsed.cumulativeSelection != null) globalGraphSettings.cumulativeSelection = parsed.cumulativeSelection;
      if (parsed.maxLabelLength != null) globalGraphSettings.maxLabelLength = parsed.maxLabelLength;
      physicsLoadSettings(parsed);
    } catch (e) { /* ignore corrupt data */ }
  }

  var saved = globalStorageLoad("graphTypeStyles", null);
  if (saved != null) {
    try {
      var parsed = JSON.parse(saved);
      for (var type in parsed) {
        if (ownProperty(globalGraphSettings.types, type) == null)
          globalGraphSettings.types[type] = {};
        var style = globalGraphSettings.types[type];
        var savedStyle = parsed[type];
        for (var attr in savedStyle)
          style[attr] = savedStyle[attr];
      }
    } catch (e) { /* ignore corrupt data */ }
  }
}

function resetGraphTypeStyle(type) {
  delete globalGraphSettings.types[type];
  saveGraphTypeStyles();
  renderGraph();
  // Re-open editor with refreshed appearance
  if (globalRecordEditorState.active && globalRecordEditorState.source === "graph")
    renderRecordEditorContent();
}

function displaySelectedNode() {
  if (!globalEnableElementPanel) return;

  globalSelected = globalCy.elements("node:selected");
  if (globalSelected.length < 1) {
    cancelRecordEditor();
    return;
  }

  let data = null;
  if (globalSelected.length == 1) {
    data = globalSelected[0].data();
    openRecordEditor(data.id, data.type, data.properties, "graph");
  }
}

function displaySelectedEdge() {
  // Like displaySelectedNode(): a batch that selects several things at once must not open the editor for the first one
  if (!globalEnableElementPanel) return;

  globalSelected = globalCy.elements("edge:selected");
  if (globalSelected.length < 1) {
    cancelRecordEditor();
    return;
  }

  if (globalSelected.length == 1) {
    let data = globalSelected[0].data();
    openRecordEditor(data.id, data.type, data.properties, "graph");
  }
}
