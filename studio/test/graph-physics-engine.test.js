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

// The live physics of the graph view, driven end to end: the real engine (js/studio-graph-physics.js) against a
// headless Cytoscape and the real d3-force, with the settings the Graph Settings panel writes.
//
// What is checked here is the wiring, not the constants (those are in graph-physics.test.js): that the simulation
// starts on the nodes the graph has, that it moves them, that a node added later joins it, that a node removed
// later leaves it, that a dragged node stays where it was dropped, that a double-clicked one floats again and
// that the toolbar switch stops and starts the whole thing.
//
//     node --test studio/test/graph-physics-engine.test.js

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const STUDIO = path.join(__dirname, "..");
const SRC_DIR = path.join(STUDIO, "src", "main", "resources", "static", "js");
const PHYSICS_SRC = fs.readFileSync(path.join(SRC_DIR, "studio-graph-physics.js"), "utf8");
const GRAPH_SRC = fs.readFileSync(path.join(SRC_DIR, "studio-graph.js"), "utf8");

const cytoscape = require(path.join(STUDIO, "node_modules", "cytoscape"));
const d3 = require(path.join(STUDIO, "node_modules", "d3-force"));

// The defaults and the pinned class live in the settings model (js/studio-graph.js): the engine reads them from
// there, so the page below has to have them too.
const constants = {};
for (const declaration of GRAPH_SRC.match(/var PHYSICS_[A-Z_]+ = [^;]+;/g)) {
  const name = declaration.match(/var ([A-Z_]+)/)[1];
  constants[name] = eval(declaration.replace(/^var /, ""));
}

/** A jQuery stub: the engine only reads and writes a handful of controls through it. */
function jqueryStub(state) {
  const chain = {
    toggleClass: (name, on) => {
      if (name === "active") state.buttonActive = on;
      return chain;
    },
    attr: (name, value) => {
      if (name === "aria-pressed") state.buttonPressed = value;
      return chain;
    },
    prop: (name, value) => {
      if (name === "checked") state.checkboxChecked = value;
      return chain;
    },
    val: () => chain,
    text: () => chain,
  };
  // A ready callback runs, like jQuery does when the document is parsed
  return (ready) => {
    if (typeof ready === "function") ready();
    return chain;
  };
}

/**
 * A Studio page with the physics engine loaded: the same globals the widget and the settings panel use.
 *
 * The engine runs in this realm (not a vm context) on purpose: Cytoscape recognises a plain object by its
 * constructor, and an object made in another realm is not one, so the positions would silently be dropped.
 */
function buildPage(elements, settings, stored, styled) {
  const state = { buttonActive: null, buttonPressed: null, checkboxChecked: null, saved: null, stored: stored };

  const globals = Object.assign(
    {
      globalGraphSettings: Object.assign({ graphSpacing: 50, physics: true }, settings),
      globalCy: null,
      saveGraphGlobalSettings: () => {
        state.saved = true;
      },
      globalStorageLoad: (key, fallback) => (key === "graphGlobalSettings" && state.stored != null ? state.stored : fallback),
      $: jqueryStub(state),
      d3,
    },
    constants
  );

  // The engine is a plain script that reads the page globals; `with` gives it exactly those, and the objects it
  // makes are the ones this realm made, which is what Cytoscape checks for.
  const factory = new Function(
    "__globals",
    "with (__globals) {" +
      PHYSICS_SRC +
      "\nreturn { physicsEnabled, physicsForceParameters, physicsStart, physicsStop, physicsTick, physicsSync," +
      " physicsScheduleSync, physicsAttach, physicsSetEnabled, physicsUpdateControls, physicsReheat," +
      " physicsSettings, physicsLoadSettings, physicsRepulsionSetting, physicsGravitySetting, togglePhysics," +
      " physicsEdgeLengthSetting, physicsPaddingSetting, physicsUnpinAll," +
      " physicsLinks, physicsLinkDistance, physicsNodeCharge, physicsFit, physicsReleaseViewport, get globalPhysics() { return globalPhysics; } }; }"
  );

  const engine = factory(globals);
  globals.globalCy = cytoscape({
    headless: true,
    // a styled graph is drawn with labels, as the page renders it; it keeps a render loop alive until destroyed
    styleEnabled: styled === true,
    elements: elements,
    style: [
      { selector: "node", style: { width: "data(size)", height: "data(size)" } },
      // what the graph widget writes: an em label size, and a vertex type with a size of its own
      { selector: "node.Sized", style: { width: 500, height: 500 } },
      { selector: "edge[label]", style: { label: "data(label)", "font-size": "0.7em", "text-outline-width": 8 } },
    ],
  });

  // The page the test drives: the engine's functions, and the globals it reads.
  const sandbox = Object.assign({}, engine, globals);
  Object.defineProperty(sandbox, "globalPhysics", {
    get: () => engine.globalPhysics,
    set: (v) => {
      engine.globalPhysics = v;
    },
  });
  // The graph the engine works on: a test can put another graph in its place, the way a new query does.
  Object.defineProperty(sandbox, "globalCy", {
    get: () => globals.globalCy,
    set: (v) => {
      globals.globalCy = v;
    },
  });

  return { sandbox, state };
}

/** Lets the simulation run: d3 ticks on a timer, so the test drives the ticks by hand. */
function settle(sandbox, ticks) {
  for (let i = 0; i < ticks; i++) sandbox.globalPhysics.sim.tick();
}

function positions(sandbox) {
  const out = {};
  sandbox.globalPhysics.nodes.forEach((n) => (out[n.id] = { x: n.x, y: n.y }));
  return out;
}

/** The charge is a function of the node (a big node repels harder), so the base strength is read on a reference-size node. */
function chargeStrength(sandbox) {
  const strength = sandbox.globalPhysics.sim.force("charge").strength();
  return typeof strength === "function" ? strength({ r: constants.PHYSICS_REFERENCE_RADIUS }) : strength;
}

/** The link distance is a function of the link (it grows with the two radii), so it is read on two reference-size nodes. */
function linkDistance(sandbox) {
  const distance = sandbox.globalPhysics.sim.force("link").distance();
  const node = { r: constants.PHYSICS_REFERENCE_RADIUS };
  return typeof distance === "function" ? distance({ source: node, target: node, labelGap: 0 }) : distance;
}

test("the simulation starts on the nodes of the graph and moves them", () => {
  const { sandbox } = buildPage([
    { data: { id: "a", size: 25 } },
    { data: { id: "b", size: 25 } },
    { data: { id: "c", size: 25 } },
  ]);

  sandbox.physicsStart();
  assert.ok(sandbox.globalPhysics != null, "the simulation started");
  assert.equal(sandbox.globalPhysics.nodes.length, 3);

  // Two nodes on top of each other: the repulsion has to separate them
  sandbox.globalCy.nodes()[1].position({ x: 0, y: 0 });
  sandbox.physicsSync();
  settle(sandbox, 300);

  const after = positions(sandbox);
  assert.notDeepEqual(after.a, after.b, "the nodes were pushed apart");
});

test("a node added to the graph joins the simulation, and one removed leaves it", () => {
  const { sandbox } = buildPage([
    { data: { id: "a", size: 25 } },
    { data: { id: "b", size: 25 } },
  ]);

  sandbox.physicsStart();
  assert.equal(sandbox.globalPhysics.nodes.length, 2);

  sandbox.globalCy.add([{ data: { id: "c", size: 25 } }]);
  sandbox.physicsSync();
  assert.equal(sandbox.globalPhysics.nodes.length, 3, "the new node joined");
  assert.ok(sandbox.globalPhysics.byId["c"] != null, "the new node is known");

  sandbox.globalCy.getElementById("b").remove();
  sandbox.physicsSync();
  assert.equal(sandbox.globalPhysics.nodes.length, 2, "the removed node left");
  assert.equal(sandbox.globalPhysics.byId["b"], undefined, "the removed node is gone");
});

test("an edge added or removed on its own reaches the link force", async () => {
  const { sandbox } = buildPage([
    { data: { id: "a", size: 25 } },
    { data: { id: "b", size: 25 } },
  ]);

  sandbox.physicsStart();
  sandbox.physicsAttach();
  const linkCount = () => sandbox.globalPhysics.sim.force("link").links().length;
  assert.equal(linkCount(), 0);

  // BOTH ENDS ARE ALREADY ON THE GRAPH: ONLY AN EDGE EVENT TELLS THE SIMULATION
  sandbox.globalCy.add([{ data: { id: "ab", source: "a", target: "b" } }]);
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.equal(linkCount(), 1, "the new edge became a spring");

  sandbox.globalCy.getElementById("ab").remove();
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.equal(linkCount(), 0, "the removed edge is no longer a spring");
});

test("a node dropped after a drag stays where it was dropped", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }, { data: { id: "b", size: 25 } }]);

  sandbox.physicsStart();
  sandbox.physicsAttach();
  const node = sandbox.globalCy.getElementById("a");

  node.emit("grab");
  node.position({ x: 300, y: 200 });
  node.emit("drag");
  node.emit("free");

  const simNode = sandbox.globalPhysics.byId["a"];
  assert.equal(simNode.fx, 300, "the node is pinned where it was dropped");
  assert.equal(simNode.fy, 200);
  assert.ok(node.hasClass(constants.PHYSICS_PINNED_CLASS), "the node shows it is pinned");

  // A double click unpins it
  node.emit("dbltap");
  assert.equal(simNode.fx, undefined, "the node floats again");
  assert.equal(simNode.fy, undefined);
  assert.ok(!node.hasClass(constants.PHYSICS_PINNED_CLASS), "the node no longer shows it is pinned");
});

test("a pinned node stays where it was dropped when a layout moves the graph", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }, { data: { id: "b", size: 25 } }]);

  sandbox.physicsStart();
  sandbox.physicsAttach();
  const node = sandbox.globalCy.getElementById("a");
  node.emit("grab");
  node.position({ x: 300, y: 200 });
  node.emit("drag");
  node.emit("free");

  // A LAYOUT OF THE WHOLE GRAPH (A NODE EXPANSION) MOVES EVERY NODE, THE PINNED ONE TOO
  sandbox.globalCy.emit("layoutstart");
  node.position({ x: 900, y: 900 });
  sandbox.globalCy.emit("layoutstop");
  settle(sandbox, 5);
  sandbox.physicsTick();

  assert.deepEqual(node.position(), { x: 300, y: 200 }, "the pinned node is back where the user dropped it");
  assert.ok(node.hasClass(constants.PHYSICS_PINNED_CLASS), "and it is still pinned");
});

test("a slider moved while a layout runs does not start the simulation over the layout", async () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }, { data: { id: "b", size: 25 } }]);

  sandbox.physicsStart();
  sandbox.physicsAttach();
  sandbox.globalCy.emit("layoutstart");
  const before = positions(sandbox);
  const cyBefore = JSON.stringify(sandbox.globalCy.nodes().map((n) => n.position()));

  sandbox.globalGraphSettings.physicsRepulsion = 20;
  sandbox.physicsReheat();
  await new Promise((resolve) => setTimeout(resolve, 150));

  assert.equal(JSON.stringify(sandbox.globalCy.nodes().map((n) => n.position())), cyBefore, "the layout still owns the nodes");
  assert.deepEqual(positions(sandbox), before, "the simulation did not move");

  // THE FORCES WERE STILL UPDATED: THEY TAKE EFFECT WHEN THE LAYOUT HANDS THE NODES OVER
  assert.equal(chargeStrength(sandbox), -20 * 50);
});

test("a click that does not move the node leaves it floating", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }]);

  sandbox.physicsStart();
  sandbox.physicsAttach();
  const node = sandbox.globalCy.getElementById("a");

  node.emit("grab");
  node.emit("free");

  const simNode = sandbox.globalPhysics.byId["a"];
  assert.equal(simNode.fx, undefined, "a click is not a drag");
  assert.ok(!node.hasClass(constants.PHYSICS_PINNED_CLASS));
});

test("a click on a pinned node keeps it pinned", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }]);

  sandbox.physicsStart();
  sandbox.physicsAttach();
  const node = sandbox.globalCy.getElementById("a");

  // Drag it and let it go: it stays where it was dropped
  node.emit("grab");
  node.position({ x: 300, y: 200 });
  node.emit("drag");
  node.emit("free");
  const simNode = sandbox.globalPhysics.byId["a"];
  assert.equal(simNode.fx, 300);

  // A click that does not move it must not unpin it: only a double click does that
  node.emit("grab");
  node.emit("free");
  assert.equal(simNode.fx, 300, "the node is still pinned");
  assert.equal(simNode.fy, 200);
  assert.ok(node.hasClass(constants.PHYSICS_PINNED_CLASS), "the node still shows it is pinned");
});

test("unpin all releases every pinned node", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }, { data: { id: "b", size: 25 } }]);

  sandbox.physicsStart();
  sandbox.physicsAttach();
  for (const id of ["a", "b"]) {
    const node = sandbox.globalCy.getElementById(id);
    node.emit("grab");
    node.position({ x: 300, y: 200 });
    node.emit("drag");
    node.emit("free");
    assert.equal(sandbox.globalPhysics.byId[id].fx, 300, "node " + id + " is pinned");
    assert.ok(node.hasClass(constants.PHYSICS_PINNED_CLASS));
  }
  sandbox.globalPhysics.sim.alpha(0);

  sandbox.physicsUnpinAll();

  for (const id of ["a", "b"]) {
    assert.equal(sandbox.globalPhysics.byId[id].fx, undefined, "node " + id + " floats again");
    assert.equal(sandbox.globalPhysics.byId[id].fy, undefined);
  }
  assert.equal(sandbox.globalCy.nodes("." + constants.PHYSICS_PINNED_CLASS).length, 0, "no node shows it is pinned");
  assert.ok(sandbox.globalPhysics.sim.alpha() > 0.01, "the graph started moving again");
});

test("unpin all with the physics off only clears the pins on the graph", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }]);

  sandbox.physicsStart();
  sandbox.physicsAttach();
  sandbox.physicsSetEnabled(false);
  const node = sandbox.globalCy.getElementById("a");
  node.addClass(constants.PHYSICS_PINNED_CLASS);

  sandbox.physicsUnpinAll();

  assert.ok(!node.hasClass(constants.PHYSICS_PINNED_CLASS), "the pin is gone");
  assert.equal(sandbox.globalPhysics, null, "no simulation was started");
});

test("the simulation writes its positions back to the graph", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }, { data: { id: "b", size: 25 } }]);

  sandbox.globalCy.nodes()[1].position({ x: 0, y: 0 });
  sandbox.physicsStart();
  settle(sandbox, 300);
  sandbox.physicsTick();

  const a = sandbox.globalCy.getElementById("a").position();
  const b = sandbox.globalCy.getElementById("b").position();
  assert.notDeepEqual(a, b, "the graph shows the nodes apart");
});

test("the switch turns the simulation off and on again", () => {
  const { sandbox, state } = buildPage([{ data: { id: "a", size: 25 } }, { data: { id: "b", size: 25 } }]);

  sandbox.physicsStart();
  assert.ok(sandbox.globalPhysics != null, "the simulation runs");

  sandbox.physicsSetEnabled(false);
  assert.equal(sandbox.globalPhysics, null, "the simulation stopped");
  assert.equal(sandbox.globalGraphSettings.physics, false, "the setting was remembered");
  assert.ok(state.saved, "the setting was saved");
  assert.equal(state.buttonActive, false, "the toolbar button shows it is off");
  assert.equal(state.buttonPressed, "false");
  assert.equal(state.checkboxChecked, false, "the settings checkbox shows it is off");

  sandbox.physicsSetEnabled(true);
  assert.ok(sandbox.globalPhysics != null, "the simulation runs again");
  assert.equal(sandbox.globalGraphSettings.physics, true);
  assert.equal(state.buttonActive, true, "the toolbar button shows it is on");
  assert.equal(state.buttonPressed, "true");
  assert.equal(state.checkboxChecked, true, "the settings checkbox shows it is on");
});

test("the switch keeps the nodes where they were", () => {
  const { sandbox } = buildPage([
    { data: { id: "a", size: 25 }, position: { x: -100, y: 0 } },
    { data: { id: "b", size: 25 }, position: { x: 100, y: 0 } },
  ]);

  sandbox.physicsStart();
  settle(sandbox, 300);
  // THE SIMULATED POSITIONS ARE WRITTEN BACK TO THE GRAPH, SO THE SWITCH COMPARES WHAT IS ON SCREEN
  sandbox.physicsTick();
  const before = sandbox.globalCy.getElementById("a").position();
  assert.notDeepEqual(before, { x: -100, y: 0 }, "the simulation moved the node before the switch");

  sandbox.physicsSetEnabled(false);
  const after = sandbox.globalCy.getElementById("a").position();
  assert.deepEqual(after, before, "the graph did not move when the simulation stopped");
});

test("a new setting reaches the running simulation", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }, { data: { id: "b", size: 25 } }]);

  sandbox.physicsStart();
  const before = chargeStrength(sandbox);

  sandbox.globalGraphSettings.physicsRepulsion = 15;
  sandbox.physicsReheat();

  const after = chargeStrength(sandbox);
  assert.notEqual(after, before, "the repulsion changed");
  assert.equal(after, -15 * 50, "the new repulsion is the one the slider asks for");
});

test("the edge length slider reaches the running simulation", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }, { data: { id: "b", size: 25 } }]);

  sandbox.physicsStart();
  assert.equal(linkDistance(sandbox), 150);

  sandbox.globalGraphSettings.physicsEdgeLength = 20;
  sandbox.physicsReheat();

  assert.equal(linkDistance(sandbox), 300);
});

test("big nodes stay far enough apart to show the label of the edge between them", () => {
  // A hub with big neighbours, the shape of the reported graph: the gravity and the springs pull them all inwards
  // The hub's type sets its own size in the graph settings, so it is drawn far bigger than data(size) says
  const elements = [{ data: { id: "hub", size: 40 }, classes: "Sized" }];
  for (let i = 0; i < 6; i++) {
    elements.push({ data: { id: "n" + i, size: 300 } });
    elements.push({ data: { id: "e" + i, source: "hub", target: "n" + i, label: "applies_to" } });
  }
  const { sandbox } = buildPage(elements, {}, null, true);

  try {
    sandbox.physicsStart();
    settle(sandbox, 500);

    const nodes = sandbox.globalPhysics.byId;
    assert.equal(nodes.hub.r, 250, "the hub is as big as it is drawn, not as data(size) says");
    const labelGap = sandbox.globalPhysics.sim.force("link").links()[0].labelGap;
    // 0.7em of a 16px font: the ten characters of the label alone take more than 10 * 11.2 * 0.5 pixels
    assert.ok(labelGap > 10 * 11.2 * 0.5 + 2 * 8, "the label needs room: " + labelGap);
    for (let i = 0; i < 6; i++) {
      const hub = nodes.hub;
      const leaf = nodes["n" + i];
      const borderGap = Math.hypot(hub.x - leaf.x, hub.y - leaf.y) - hub.r - leaf.r;
      assert.ok(borderGap >= labelGap - 1, "the borders of hub and n" + i + " ended " + borderGap + " apart, the label needs " + labelGap);
    }
  } finally {
    sandbox.physicsStop();
    sandbox.globalCy.destroy();
  }
});

test("an edge label that does not wrap needs the room of all its text on one line", () => {
  // Edges keep Cytoscape's text-wrap: none, so the canvas draws the newline as a space and both halves side by side
  const { sandbox } = buildPage(
    [
      { data: { id: "a", size: 25 } },
      { data: { id: "b", size: 25 } },
      { data: { id: "ab", source: "a", target: "b", label: "relationship\nrelationship" } },
      { data: { id: "ba", source: "b", target: "a", label: "relationship relationship" } },
    ],
    {},
    null,
    true
  );

  try {
    const links = sandbox.physicsLinks(sandbox.globalCy.edges(), { a: {}, b: {} });
    assert.equal(links[0].labelGap, links[1].labelGap, "the newline takes the room of the space it is drawn as");
  } finally {
    sandbox.globalCy.destroy();
  }
});

test("the settings of the graph keep the physics ones", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }], {
    physicsRepulsion: 11,
    physicsGravity: 3,
    physicsEdgeLength: 7,
    physicsPadding: 2,
  });

  assert.equal(sandbox.physicsSettings().physicsRepulsion, 11);
  assert.equal(sandbox.physicsSettings().physicsGravity, 3);
  assert.equal(sandbox.physicsSettings().physicsEdgeLength, 7);
  assert.equal(sandbox.physicsSettings().physicsPadding, 2);
  assert.equal(sandbox.physicsRepulsionSetting(), 11);
  assert.equal(sandbox.physicsGravitySetting(), 3);
  assert.equal(sandbox.physicsEdgeLengthSetting(), 7);
  assert.equal(sandbox.physicsPaddingSetting(), 2);

  // A settings file without the physics keys leaves the defaults in place
  sandbox.physicsLoadSettings({ graphSpacing: 50 });
  assert.equal(sandbox.physicsRepulsionSetting(), 11, "what was there stays there");
});

test("the toolbar shows the stored setting before any graph is rendered", () => {
  const { state } = buildPage([{ data: { id: "a", size: 25 } }], { physics: true }, JSON.stringify({ physics: false }));

  assert.equal(state.buttonActive, false, "the toolbar button shows the stored setting");
  assert.equal(state.buttonPressed, "false");
  assert.equal(state.checkboxChecked, false, "the settings checkbox shows it is off");
});

test("a corrupt setting cannot put anything but a number in the settings panel", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }], {
    physicsRepulsion: '8" onmouseover="alert(1)',
    physicsGravity: "not a number",
    physicsEdgeLength: "not a number",
    physicsPadding: '2" onmouseover="alert(1)',
  });

  assert.equal(sandbox.physicsRepulsionSetting(), 8, "the repulsion is the number the setting starts with");
  assert.equal(sandbox.physicsGravitySetting(), 5, "the gravity falls back to the default");
  assert.equal(typeof sandbox.physicsRepulsionSetting(), "number");
  assert.equal(typeof sandbox.physicsGravitySetting(), "number");
  assert.equal(sandbox.physicsEdgeLengthSetting(), 10, "the edge length falls back to the default");
  assert.equal(sandbox.physicsPaddingSetting(), 2, "the padding is the number the setting starts with");
  assert.equal(typeof sandbox.physicsEdgeLengthSetting(), "number");
  assert.equal(typeof sandbox.physicsPaddingSetting(), "number");
});

test("physics turned on during a layout waits for the layout to finish", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }, { data: { id: "b", size: 25 } }]);

  sandbox.physicsAttach();

  // A LAYOUT TAKES THE NODES OVER
  sandbox.globalCy.emit("layoutstart");
  assert.equal(sandbox.globalPhysics, null, "the simulation is not running during a layout");

  // TURNING THE PHYSICS ON IN THE MIDDLE OF THE LAYOUT MUST NOT START IT: THE LAYOUT OWNS THE NODES
  sandbox.physicsSetEnabled(true);
  assert.equal(sandbox.globalPhysics, null, "the simulation waits for the layout");

  // WHEN THE LAYOUT ENDS, THE SIMULATION TAKES OVER
  sandbox.globalCy.emit("layoutstop");
  assert.ok(sandbox.globalPhysics != null, "the simulation started with the layout");
});

test("physics turned off during a layout leaves the layout in charge", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }, { data: { id: "b", size: 25 } }]);

  sandbox.physicsStart();
  sandbox.physicsAttach();
  assert.ok(sandbox.globalPhysics != null, "the simulation runs");

  sandbox.globalCy.emit("layoutstart");
  sandbox.physicsSetEnabled(false);
  assert.equal(sandbox.globalPhysics, null, "the simulation stopped");
  assert.equal(sandbox.globalGraphSettings.physics, false, "the setting was remembered");

  // THE LAYOUT IS STILL RUNNING: TURNING THE PHYSICS ON MUST WAIT FOR IT
  sandbox.physicsSetEnabled(true);
  assert.equal(sandbox.globalPhysics, null, "the simulation waits for the layout");

  sandbox.globalCy.emit("layoutstop");
  assert.ok(sandbox.globalPhysics != null, "the simulation started with the layout");
});

test("a link to a node the simulation does not know is left out", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }]);
  const edge = (source, target) => ({ data: (key) => (key === "source" ? source : target) });

  // d3 refuses a link to a node it does not know, and it would take the whole simulation down with it
  const links = sandbox.physicsLinks([edge("a", "a"), edge("a", "not-on-the-graph")], { a: { id: "a" } });

  assert.equal(links.length, 1, "the link to the unknown node was left out");
  assert.equal(links[0].source, "a");
  assert.equal(links[0].target, "a");
});

test("a node with an edge to itself does not break the simulation", () => {
  const { sandbox } = buildPage([
    { data: { id: "a", size: 25 } },
    { data: { id: "e1", source: "a", target: "a" } },
  ]);

  sandbox.physicsStart();
  assert.ok(sandbox.globalPhysics != null, "the simulation started");

  settle(sandbox, 50);
  assert.equal(sandbox.globalPhysics.nodes.length, 1, "the node is still in the simulation");
});

test("the simulation does not take a node away from the user who is dragging it", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }, { data: { id: "b", size: 25 } }]);

  sandbox.physicsStart();
  settle(sandbox, 50);

  const node = sandbox.globalCy.getElementById("a");
  // The renderer sets this flag when the mouse takes hold of the node
  node[0]._private.grabbed = true;

  // THE SIMULATION WANTS THE NODE SOMEWHERE ELSE: THE USER HAS IT
  sandbox.globalPhysics.byId["a"].x = 9999;
  sandbox.physicsTick();

  assert.notEqual(node.position("x"), 9999, "the node stayed where the user is holding it");
});

test("the simulation of a graph that is no longer on screen stops", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }]);

  sandbox.physicsStart();
  assert.ok(sandbox.globalPhysics != null, "the simulation runs");

  // A new query put another graph in its place
  sandbox.globalCy = null;
  sandbox.physicsTick();

  assert.equal(sandbox.globalPhysics, null, "the orphaned simulation stopped");
});

test("no simulation runs while the physics is off", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }], { physics: false });

  sandbox.physicsStart();
  assert.equal(sandbox.globalPhysics, null, "the simulation did not start");

  sandbox.physicsSync();
  assert.equal(sandbox.globalPhysics, null, "the simulation did not start on a sync either");
});

test("a layout that never announces its end still hands the nodes to the simulation", async () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }]);

  sandbox.physicsAttach();
  sandbox.globalCy.emit("layoutstart");
  assert.equal(sandbox.globalPhysics, null, "the layout has the nodes");

  // A TAB IN THE BACKGROUND NEVER FINISHES AN ANIMATION: THE FALLBACK TIMER HANDS THE NODES OVER
  await new Promise((resolve) => setTimeout(resolve, 1800));
  assert.ok(sandbox.globalPhysics != null, "the simulation took the nodes over");
});

/** Runs the simulation the way d3's timer does: a step, then the 'tick' handler. */
function run(sandbox, ticks) {
  for (let i = 0; i < ticks; i++) {
    sandbox.globalPhysics.sim.tick();
    sandbox.physicsTick();
  }
}

test("a hub with big circles settles with its links at their length, not stretched by the collision force", () => {
  // A hub of radius 120 and leaves of radius 60: the two radii alone are 180, more than the 150 ideal edge length.
  // A spring that ignores the radii pulls each leaf in while the collision force pushes it out, and the link
  // settles 1.37 times longer than the length the spring wants; with the radii in the length it settles at 1.1
  const elements = [{ data: { id: "hub", size: 240 } }];
  for (let i = 0; i < 8; i++) {
    elements.push({ data: { id: "leaf" + i, size: 120 } });
    elements.push({ data: { id: "e" + i, source: "hub", target: "leaf" + i } });
  }
  const { sandbox } = buildPage(elements);
  sandbox.globalCy.nodes().forEach((n, i) => n.position({ x: Math.cos(i) * 40, y: Math.sin(i) * 40 }));

  sandbox.physicsStart();
  run(sandbox, 600);

  const link = sandbox.globalPhysics.sim.force("link");
  for (const l of link.links()) {
    const strain = Math.hypot(l.source.x - l.target.x, l.source.y - l.target.y) / link.distance()(l);
    assert.ok(strain <= 1.2, "a link settled " + strain.toFixed(2) + " times its length");
  }
});

test("a big node repels harder than a small one, and none below the reference size repels less than the base", () => {
  const parameters = { chargeStrength: -400 };
  const ref = constants.PHYSICS_REFERENCE_RADIUS;
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }]);

  assert.equal(sandbox.physicsNodeCharge(parameters, ref), -400, "the reference node keeps the base strength");
  assert.equal(sandbox.physicsNodeCharge(parameters, ref / 4), -400, "a smaller node is not weaker than the base");
  assert.equal(sandbox.physicsNodeCharge(parameters, ref * 4), -800, "four times the radius repels twice as hard");
});

test("a link is as long as the two radii plus the gap between surfaces the slider asks for", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 240 } }]);
  const parameters = sandbox.physicsForceParameters({ graphSpacing: 50 });

  // Radius 120 twice, and the 150 ideal edge length is the gap between two DEFAULT-size nodes: 150 - 2 * 12.5 of surface gap
  assert.equal(sandbox.physicsLinkDistance(parameters, 120, 120), 240 + 125);
  assert.equal(sandbox.physicsLinkDistance(parameters, 12.5, 12.5), 150, "two default-size nodes keep the documented length");
  assert.equal(sandbox.physicsLinkDistance(parameters, 7.5, 7.5), 140, "smaller nodes keep the same gap between surfaces, so the centres come closer");
});

test("every level of the edge length slider above the floor lengthens a link", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }]);
  const lengths = [];
  for (let level = 1; level <= constants.PHYSICS_MAX_LEVEL; level++) {
    const parameters = sandbox.physicsForceParameters({ graphSpacing: 50, physicsEdgeLength: level });
    lengths.push(sandbox.physicsLinkDistance(parameters, 20, 20));
  }
  for (let i = 1; i < lengths.length; i++) assert.ok(lengths[i] >= lengths[i - 1], "level " + (i + 1) + " is not shorter than " + i);
  // The surface gap is floored at twice the padding (25 at spacing 50), which levels 1 to 3 share
  for (let level = 4; level <= constants.PHYSICS_MAX_LEVEL; level++)
    assert.ok(lengths[level - 1] > lengths[level - 2], "level " + level + " is longer than " + (level - 1));
});

test("the viewport follows the settling graph until the user takes it with a drag on the background", () => {
  const { sandbox } = buildPage([
    { data: { id: "a", size: 25 } },
    { data: { id: "b", size: 25 } },
    { data: { id: "e", source: "a", target: "b" } },
  ]);
  let fits = 0;
  sandbox.globalCy.fit = () => fits++;
  sandbox.physicsAttach();
  sandbox.physicsStart();

  run(sandbox, constants.PHYSICS_FIT_EVERY_TICKS * 3);
  assert.equal(fits, 3, "the viewport was refitted every " + constants.PHYSICS_FIT_EVERY_TICKS + " steps");

  sandbox.globalCy.emit("tapstart"); // a tap that starts on the background: a pan
  run(sandbox, constants.PHYSICS_FIT_EVERY_TICKS * 3);
  sandbox.physicsFit();
  assert.equal(fits, 3, "the pan ends the following, the final fit included");
});

test("a tap on a node, a plain click, or a fit by a layout or the fullscreen button is not the user taking the viewport", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }, { data: { id: "b", size: 25 } }]);
  let fits = 0;
  sandbox.globalCy.fit = () => {
    fits++;
    sandbox.globalCy.emit("zoom"); // a real fit announces its zoom and pan, whoever asks for it
    sandbox.globalCy.emit("pan");
  };
  sandbox.physicsAttach();
  sandbox.physicsStart();

  sandbox.globalCy.nodes()[0].emit("tapstart"); // a press on a node
  sandbox.globalCy.nodes()[0].emit("grab"); // a click: grabbed and freed without moving
  sandbox.globalCy.nodes()[0].emit("free");
  run(sandbox, constants.PHYSICS_FIT_EVERY_TICKS * 3);
  assert.equal(fits, 3, "the following went on");
});

test("a node the user really drags ends the following", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }, { data: { id: "b", size: 25 } }]);
  let fits = 0;
  sandbox.globalCy.fit = () => fits++;
  sandbox.physicsAttach();
  sandbox.physicsStart();

  sandbox.globalCy.nodes()[0].emit("drag");
  run(sandbox, constants.PHYSICS_FIT_EVERY_TICKS * 3);
  assert.equal(fits, 0);
});

test("the user's viewport survives the physics being switched off and on, and a new graph is followed again", () => {
  const { sandbox } = buildPage([{ data: { id: "a", size: 25 } }, { data: { id: "b", size: 25 } }]);
  let fits = 0;
  sandbox.globalCy.fit = () => fits++;
  sandbox.physicsAttach();
  sandbox.physicsStart();
  sandbox.physicsReleaseViewport();

  sandbox.physicsSetEnabled(false);
  sandbox.physicsSetEnabled(true);
  run(sandbox, constants.PHYSICS_FIT_EVERY_TICKS * 3);
  assert.equal(fits, 0, "the switch did not take the viewport back");

  sandbox.physicsAttach(); // what a new query does to the graph that is on screen
  sandbox.physicsStart();
  run(sandbox, constants.PHYSICS_FIT_EVERY_TICKS * 3);
  assert.equal(fits, 3, "a new graph is followed");
});
