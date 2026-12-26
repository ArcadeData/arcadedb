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

// Graph filters: hide and show what is already on the canvas without losing the graph.
//
// Cut and Crop remove elements and re-run the layout; a filter only marks elements with a CSS class whose style is
// `display: none`, so positions, pins (physics), selection of the visible elements and the viewport stay as they are, no
// layout runs and nothing is requested from the server. The filter has two parts:
//
//   - a type switch: a hidden type hides all its elements, and every edge touching a hidden vertex is hidden with it
//   - property conditions: `Entity.name contains kiss`. A condition applies ONLY to elements of its own type and hides
//     the elements of that type that do not match it (a missing or null property does not match). Conditions on the
//     same type are ANDed.
//
// The decision functions (graphFilterValueMatches, graphFilterElementVisible, graphFilterBuildCondition) are pure and the
// Cytoscape part (graphFilterApply, graphFilterInventory) only takes the cy instance as an argument, so all of it is
// tested without a browser (studio/test/graph-filter.test.js). The rest of this file is the thin DOM wiring of the
// Filters panel in query.html.

var GRAPH_FILTER_HIDDEN_CLASS = "graph-filtered-out";
var GRAPH_FILTER_OPERATORS = ["contains", "=", "!=", ">", ">=", "<", "<="];
var GRAPH_FILTER_NUMERIC_OPERATORS = [">", ">=", "<", "<="];

var globalGraphFilter = graphFilterNewState();

function graphFilterNewState() {
  return { hiddenTypes: Object.create(null), conditions: [] };
}

function graphFilterIsActive(state) {
  return state.conditions.length > 0 || Object.keys(state.hiddenTypes).length > 0;
}

// A finite number from a number or a numeric string, otherwise null (booleans, empty strings and objects are not numbers)
function graphFilterToNumber(value) {
  if (typeof value === "number") return isFinite(value) ? value : null;
  if (typeof value === "string" && value.trim() !== "") {
    const n = Number(value);
    return isFinite(n) ? n : null;
  }
  return null;
}

// Whether a property value satisfies `value <operator> operand`. Contains is a case-insensitive substring test on any
// value; the comparisons are numeric when both sides are numbers, and = / != fall back to a case-insensitive text
// comparison. A missing or null value never matches, not even for !=. A list matches when any of its items does (for
// != when none of them equals the operand).
function graphFilterValueMatches(value, operator, operand) {
  if (value == null) return false;

  if (Array.isArray(value)) {
    if (operator === "!=") return !graphFilterValueMatches(value, "=", operand);
    for (let i = 0; i < value.length; i++) if (graphFilterValueMatches(value[i], operator, operand)) return true;
    return false;
  }

  if (operator === "contains") {
    const text = typeof value === "object" ? JSON.stringify(value) : String(value);
    return text.toLowerCase().indexOf(String(operand).toLowerCase()) > -1;
  }

  const a = graphFilterToNumber(value);
  const b = graphFilterToNumber(operand);
  if (a !== null && b !== null) {
    switch (operator) {
      case "=":
        return a === b;
      case "!=":
        return a !== b;
      case ">":
        return a > b;
      case ">=":
        return a >= b;
      case "<":
        return a < b;
      case "<=":
        return a <= b;
    }
    return false;
  }

  if (operator === "=") return String(value).toLowerCase() === String(operand).toLowerCase();
  if (operator === "!=") return String(value).toLowerCase() !== String(operand).toLowerCase();
  return false;
}

// Whether an element of `type` with these properties passes the filter ON ITS OWN (the type switch and the conditions of
// its type); whether a hidden endpoint hides an edge is decided by graphFilterApply
function graphFilterElementVisible(state, type, properties) {
  if (state.hiddenTypes[type]) return false;

  const conditions = state.conditions;
  for (let i = 0; i < conditions.length; i++) {
    const c = conditions[i];
    if (c.type !== type) continue;
    if (!graphFilterValueMatches(properties != null ? properties[c.property] : null, c.operator, c.value)) return false;
  }
  return true;
}

// Validates what the user typed into the condition form: returns {condition} or {error}
function graphFilterBuildCondition(type, property, operator, rawValue) {
  if (type == null || type === "") return { error: "Choose a type" };
  if (property == null || property === "") return { error: "Choose a property" };
  if (GRAPH_FILTER_OPERATORS.indexOf(operator) < 0) return { error: "Unknown operator" };

  const text = rawValue == null ? "" : String(rawValue);
  if (GRAPH_FILTER_NUMERIC_OPERATORS.indexOf(operator) > -1) {
    const n = graphFilterToNumber(text);
    if (n === null) return { error: "Operator '" + operator + "' needs a number" };
    return { condition: { type: type, property: property, operator: operator, value: n } };
  }
  return { condition: { type: type, property: property, operator: operator, value: text } };
}

// The style rule that makes a hidden element disappear; renderGraph() adds it after the type styles
function graphFilterStyleRule() {
  return { selector: "." + GRAPH_FILTER_HIDDEN_CLASS, style: { display: "none" } };
}

function graphFilterDefaultOperator(numeric) {
  return numeric ? ">=" : "contains";
}

function graphFilterDescribeCondition(c) {
  return c.type + "." + c.property + " " + c.operator + " " + c.value;
}

function graphFilterIsHidden(ele) {
  return ele.hasClass(GRAPH_FILTER_HIDDEN_CLASS);
}

// Applies the filter to every element of `cy`: nodes first, then the edges (an edge is hidden when its own type or
// condition says so, or when either endpoint is hidden). Only a class is toggled: no element is removed or moved, no
// layout runs. An element that becomes hidden is unselected, so cut, crop and export never act on what cannot be seen.
function graphFilterApply(cy, state) {
  cy.batch(function () {
    cy.nodes().forEach(function (node) {
      graphFilterSetHidden(node, !graphFilterElementVisible(state, node.data("type"), node.data("properties")));
    });
    cy.edges().forEach(function (edge) {
      const hidden =
        !graphFilterElementVisible(state, edge.data("type"), edge.data("properties")) ||
        graphFilterIsHidden(edge.source()) ||
        graphFilterIsHidden(edge.target());
      graphFilterSetHidden(edge, hidden);
    });
  });
}

function graphFilterSetHidden(ele, hidden) {
  if (ele.hasClass(GRAPH_FILTER_HIDDEN_CLASS) === hidden) return;
  ele.toggleClass(GRAPH_FILTER_HIDDEN_CLASS, hidden);
  if (hidden && ele.selected()) ele.unselect();
}

// A record's own properties come before the system ones (@rid, @cat, ...), so the condition form starts on a real property.
function graphFilterPropertyOrder(a, b) {
  const aSystem = a.startsWith("@");
  const bSystem = b.startsWith("@");
  if (aSystem !== bSystem) return aSystem ? 1 : -1;
  return a < b ? -1 : a > b ? 1 : 0;
}

// What is on the canvas, by type: {vertexTypes: [...], edgeTypes: [...]} sorted by name, each entry
// {type, edge, loaded, visible, properties: [{name, numeric}]}. `numeric` is true when every non-null value of that
// property on the loaded elements of the type is a number, which picks the default operator of the condition form.
// Built from the elements themselves, never from the database totals or the saved styles.
function graphFilterInventory(cy) {
  const byType = Object.create(null);
  cy.elements().forEach(function (ele) {
    const type = ele.data("type");
    let entry = byType[type];
    if (entry == null) {
      entry = { type: type, edge: ele.isEdge(), loaded: 0, visible: 0, props: Object.create(null) };
      byType[type] = entry;
    }
    entry.loaded++;
    if (!graphFilterIsHidden(ele)) entry.visible++;

    const props = ele.data("properties");
    if (props != null)
      for (const name in props) {
        const value = props[name];
        let p = entry.props[name];
        if (p === undefined) {
          p = { valued: false, numeric: true };
          entry.props[name] = p;
        }
        if (value != null) {
          p.valued = true;
          if (graphFilterToNumber(value) === null) p.numeric = false;
        }
      }
  });

  const result = { vertexTypes: [], edgeTypes: [] };
  Object.keys(byType)
    .sort()
    .forEach(function (type) {
      const entry = byType[type];
      const properties = Object.keys(entry.props)
        .sort(graphFilterPropertyOrder)
        .map(function (name) {
          return { name: name, numeric: entry.props[name].valued && entry.props[name].numeric };
        });
      (entry.edge ? result.edgeTypes : result.vertexTypes).push({ type: type, edge: entry.edge, loaded: entry.loaded, visible: entry.visible, properties: properties });
    });
  return result;
}

// ---- DOM wiring (the Filters panel of the graph toolbar, see query.html) ----

function toggleGraphFilterPanel() {
  const panel = $("#graphFilterPanel");
  panel.toggleClass("d-none");
  $("#graphFilterBtn").attr("aria-expanded", panel.hasClass("d-none") ? "false" : "true");
  graphFilterRefreshUi();
}

// Escape closes the panel when focus is in it or on its button, and puts focus back on the button
function graphFilterPanelEscape(event) {
  if (event.key !== "Escape") return;
  const panel = $("#graphFilterPanel");
  if (panel.length === 0 || panel.hasClass("d-none")) return;
  const target = event.target;
  if (!panel[0].contains(target) && target !== $("#graphFilterBtn")[0]) return;
  toggleGraphFilterPanel();
  $("#graphFilterBtn").trigger("focus");
}

if (typeof document !== "undefined") $(document).on("keydown", graphFilterPanelEscape);

// Applies the current filter to the canvas and refreshes the panel. No server call, no layout. With no filter set and
// nothing hidden (every append and expansion calls this) the canvas is left alone.
function graphFilterRun() {
  if (globalCy != null && (graphFilterIsActive(globalGraphFilter) || globalCy.elements("." + GRAPH_FILTER_HIDDEN_CLASS).length > 0))
    graphOperationInBatch(function () {
      graphFilterApply(globalCy, globalGraphFilter);
    });
  graphFilterRefreshUi();
}

// A replacement result starts with no filter; called by renderGraph() once the new canvas exists
function graphFilterReset() {
  globalGraphFilter = graphFilterNewState();
  $("#graphFilterCondValue").val("");
  graphFilterRefreshUi();
}

function graphFilterToggleType(type, visible) {
  if (visible) delete globalGraphFilter.hiddenTypes[type];
  else globalGraphFilter.hiddenTypes[type] = true;
  graphFilterRun();
}

function graphFilterShowAll() {
  globalGraphFilter = graphFilterNewState();
  graphFilterRun();
}

function graphFilterAddCondition() {
  const result = graphFilterBuildCondition(
    $("#graphFilterCondType").val(),
    $("#graphFilterCondProp").val(),
    $("#graphFilterCondOp").val(),
    $("#graphFilterCondValue").val()
  );
  if (result.error != null) {
    globalNotify("Filters", result.error, "warning");
    return;
  }
  globalGraphFilter.conditions.push(result.condition);
  $("#graphFilterCondValue").val("");
  graphFilterRun();
}

function graphFilterRemoveCondition(index) {
  globalGraphFilter.conditions.splice(index, 1);
  graphFilterRun();
}

function graphFilterConditionTypeChanged() {
  graphFilterFillPropertyOptions(graphFilterInventoryByType(globalCy != null ? graphFilterInventory(globalCy) : null), null);
}

function graphFilterConditionPropertyChanged() {
  const numeric = $("#graphFilterCondProp option:selected").data("numeric") === true;
  $("#graphFilterCondOp").val(graphFilterDefaultOperator(numeric));
}

function graphFilterInventoryByType(inventory) {
  const map = Object.create(null);
  if (inventory != null) inventory.vertexTypes.concat(inventory.edgeTypes).forEach(function (entry) { map[entry.type] = entry; });
  return map;
}

function graphFilterFillPropertyOptions(byType, keep) {
  const select = $("#graphFilterCondProp");
  const entry = byType[$("#graphFilterCondType").val()];
  select.empty();
  if (entry != null)
    entry.properties.forEach(function (p) {
      select.append($("<option>").val(p.name).text(p.name).data("numeric", p.numeric));
    });
  if (keep != null && select.find("option").filter(function () { return this.value === keep; }).length > 0) select.val(keep);
  graphFilterConditionPropertyChanged();
}

function graphFilterRenderTypeRows(entries, hiddenTypes) {
  if (entries.length === 0) return '<div class="small text-muted">None on the canvas</div>';

  let html = "";
  for (let i = 0; i < entries.length; i++) {
    const entry = entries[i];
    const color = getOrCreateStyleTypeAttrib(entry.type, "shapeColor");
    html +=
      '<label class="graph-filter-row">' +
      '<input type="checkbox" class="form-check-input mt-0"' +
      (hiddenTypes[entry.type] ? "" : " checked") +
      studioAction("graphFilterToggleType", [entry.type, STUDIO_ARG_CHECKED], "change") +
      ' aria-label="Show ' + escapeHtml(entry.type) + '">' +
      '<span class="graph-filter-swatch' + (entry.edge ? " graph-filter-swatch-edge" : "") + '" style="background-color: ' + escapeHtml(color != null ? color : "gray") + '"></span>' +
      '<span class="graph-filter-name">' + escapeHtml(entry.type) + "</span>" +
      '<span class="graph-filter-count" title="visible / loaded">' + entry.visible + "/" + entry.loaded + "</span>" +
      "</label>";
  }
  return html;
}

function graphFilterRefreshUi() {
  const active = graphFilterIsActive(globalGraphFilter);
  const hiddenCount = globalCy != null ? globalCy.elements("." + GRAPH_FILTER_HIDDEN_CLASS).length : 0;
  $("#graphFilterBtn").toggleClass("active", active);
  $("#graphFilterBadge").text(hiddenCount).toggleClass("d-none", !active);

  if ($("#graphFilterPanel").hasClass("d-none")) return;

  const inventory = globalCy != null ? graphFilterInventory(globalCy) : { vertexTypes: [], edgeTypes: [] };
  const hiddenTypes = globalGraphFilter.hiddenTypes;
  $("#graphFilterVertexTypes").html(graphFilterRenderTypeRows(inventory.vertexTypes, hiddenTypes));
  $("#graphFilterEdgeTypes").html(graphFilterRenderTypeRows(inventory.edgeTypes, hiddenTypes));
  $("#graphFilterSummary").text(active ? hiddenCount + " element" + (hiddenCount === 1 ? "" : "s") + " hidden" : "Nothing hidden");

  let conditionsHtml = "";
  globalGraphFilter.conditions.forEach(function (c, index) {
    conditionsHtml +=
      '<div class="graph-filter-condition"><span class="graph-filter-name">' + escapeHtml(graphFilterDescribeCondition(c)) + "</span>" +
      '<button type="button" class="btn btn-sm btn-link p-0" aria-label="Remove condition"' + studioAction("graphFilterRemoveCondition", [index]) + '><i class="fa fa-times"></i></button></div>';
  });
  $("#graphFilterConditions").html(conditionsHtml);

  // The form keeps what the user chose while the lists change underneath it (an expansion adds types and properties)
  const byType = graphFilterInventoryByType(inventory);
  const typeSelect = $("#graphFilterCondType");
  const keepType = typeSelect.val();
  const keepProperty = $("#graphFilterCondProp").val();
  const keepOperator = $("#graphFilterCondOp").val();
  typeSelect.empty();
  inventory.vertexTypes.concat(inventory.edgeTypes).forEach(function (entry) {
    if (entry.properties.length > 0) typeSelect.append($("<option>").val(entry.type).text(entry.type));
  });
  if (keepType != null && byType[keepType] != null && typeSelect.find("option").filter(function () { return this.value === keepType; }).length > 0) typeSelect.val(keepType);
  graphFilterFillPropertyOptions(byType, keepProperty);
  if (keepProperty === $("#graphFilterCondProp").val() && keepOperator != null) $("#graphFilterCondOp").val(keepOperator);
}
