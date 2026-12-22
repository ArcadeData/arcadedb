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
