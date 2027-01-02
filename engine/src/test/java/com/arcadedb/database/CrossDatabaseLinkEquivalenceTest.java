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
package com.arcadedb.database;

import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A graph split over two linked databases (issue #15819) answers a pattern that starts in the source database as the same graph kept in one
 * database does, whatever operator the planner picks.
 * <p>
 * o1 -Contains-> bike, car; o2 -Contains-> car; o1 -Next-> o2 | bike -Has-> wheel; car -Has-> wheel; wheel -Has-> spoke; bike -Fits-> car
 */
class CrossDatabaseLinkEquivalenceTest {
  private static final String   ROOT   = "target/databases/CrossDatabaseLinkEquivalenceTest";
  private static final String[] CYPHER = {
      "MATCH (o:Order)-[:Contains]->(p) RETURN o.name, p.name",
      "MATCH (o:Order)-[:Contains]->(p:Product) RETURN o.name, p.name",
      "MATCH (o:Order)-[:Contains]->(p:Product {name: 'car'}) RETURN o.name, p.name",
      "MATCH (o:Order)-[:Contains]->(p:Product) WHERE p.name = 'car' RETURN o.name",
      "MATCH (p:Product)<-[:Contains]-(o:Order) RETURN o.name, p.name",
      "MATCH (p)<-[:Contains]-(o) RETURN o.name, p.name",
      "MATCH (o)-[:Contains]->(p) RETURN o.name, p.name",
      "MATCH (o)-[r:Contains]->(p) RETURN o.name, p.name, type(r)",
      "MATCH (o:Order)-->(p) RETURN o.name, p.name",
      "MATCH (o:Order)--(p) RETURN o.name, p.name",
      "MATCH (o:Order)-[:Contains]->(p:Product)-[:Has]->(q:Product) RETURN o.name, p.name, q.name",
      "MATCH (q:Product)<-[:Has]-(p:Product)<-[:Contains]-(o:Order) RETURN o.name, p.name, q.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:Has]->(q)-[:Has]->(s) RETURN o.name, s.name",
      "MATCH (o:Order {name: 'o1'})-[:Contains]->(p)-[:Has]->(q {name: 'wheel'}) RETURN p.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:Has]->(q)<-[:Has]-(p2) RETURN o.name, p.name, p2.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:Fits]->(q) RETURN o.name, p.name, q.name",
      "MATCH (o:Order)-[:Contains]->(p)<-[:Fits]-(q) RETURN o.name, p.name, q.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:Fits]-(q) RETURN o.name, p.name, q.name",
      "MATCH (o:Order)-[:Contains]->(p)--(q) RETURN o.name, p.name, q.name",
      "MATCH (o:Order)-[:Contains]->(p)<--(q) RETURN o.name, p.name, q.name",
      "MATCH (o:Order)-[:Contains]->(p)<-[:Contains]-(o2:Order) RETURN o.name, p.name, o2.name",
      "MATCH (o:Order)-[:Contains]->(p), (o2:Order)-[:Contains]->(p) RETURN o.name, p.name, o2.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:Fits]->(q), (o)-[:Contains]->(q) RETURN o.name, p.name, q.name",
      "MATCH (o:Order)-[:Next]->(o2)-[:Contains]->(p) RETURN o.name, o2.name, p.name",
      "MATCH (o:Order)-[*1..3]->(q) RETURN o.name, q.name",
      "MATCH (o:Order)-[*0..2]->(q:Product) RETURN o.name, q.name",
      "MATCH (o:Order)-[*1..2]-(q) RETURN o.name, q.name",
      "MATCH (o:Order)-[:Contains|Has*1..3]->(q) RETURN DISTINCT o.name, q.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:Has*1..3]->(q) RETURN DISTINCT q.name",
      "MATCH path = (o:Order)-[:Contains]->()-[:Has*]->(q) RETURN length(path), [n IN nodes(path) | n.name], q.name",
      "MATCH (o:Order)-[:Contains]->(p) RETURN o.name, count(p)",
      "MATCH (o:Order)-[:Contains]->(p:Product) RETURN count(*)",
      "MATCH (o:Order)-[:Contains]->(p) RETURN count(DISTINCT p)",
      "MATCH (o:Order)-[:Contains]->(p)-[:Has]->(q) RETURN count(*)",
      "MATCH (o:Order)-[:Contains]->(p:Product)-[:Has]->(q:Product) RETURN count(*)",
      "MATCH (o:Order)-[:Contains]->(p)-[:Has]->(q)-[:Has]->(s) RETURN count(*)",
      "MATCH (o:Order)-[r:Contains]->() RETURN count(r)",
      "MATCH (o:Order)-[:Contains]->(p) RETURN p.name, count(o)",
      "MATCH (o:Order)-[:Contains]->(p)-[:Has]->(q) RETURN q.name, count(*)",
      "MATCH (o:Order)-[:Contains]->(p) OPTIONAL MATCH (p)-[:Fits]->(q) RETURN o.name, p.name, q.name",
      "MATCH (o:Order) OPTIONAL MATCH (o)-[:Contains]->(p:Product {name: 'bike'}) RETURN o.name, p.name",
      "MATCH (o:Order) OPTIONAL MATCH (o)-[:Contains]->(p)-[:Has]->(q) RETURN o.name, collect(q.name)",
      "MATCH (o:Order) WHERE (o)-[:Contains]->(:Product {name: 'bike'}) RETURN o.name",
      "MATCH (o:Order) WHERE NOT (o)-[:Contains]->(:Product {name: 'bike'}) RETURN o.name",
      "MATCH (o:Order) WHERE (o)-[:Contains]->(:Product) RETURN o.name",
      "MATCH (o:Order) WHERE NOT (o)-[:Contains]->(:Order) RETURN o.name",
      "MATCH (o:Order)-[:Contains]->(p) WHERE (p)-[:Fits]->() RETURN o.name, p.name",
      "MATCH (o:Order)-[:Contains]->(p) WHERE (p)<-[:Fits]-() RETURN o.name, p.name",
      "MATCH (o:Order)-[:Contains]->(p) WHERE NOT (p)-[:Fits]->() RETURN o.name, p.name",
      "MATCH (o:Order)-[:Contains]->(p) WHERE (p)-[:Has]->(:Product) RETURN o.name, p.name",
      "MATCH (o:Order), (o2:Order)-[:Contains]->(p) WHERE (o)-[:Contains]->(p) RETURN o.name, o2.name, p.name",
      "MATCH (o:Order), (o2:Order)-[:Contains]->(p) WHERE (p)<-[:Contains]-(o) RETURN o.name, o2.name, p.name",
      "MATCH (o:Order), (o2:Order)-[:Contains]->(p) WHERE (o)--(p) RETURN o.name, o2.name, p.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:Has]->(q) WHERE (p)-[:Has]->(q) AND NOT (q)-[:Has]->(p) RETURN o.name, p.name",
      "MATCH (o:Order)-[:Contains]->(p), (o)-[:Contains]->(q) WHERE (p)-[:Fits]->(q) RETURN o.name, p.name, q.name",
      "MATCH (o:Order)-[:Contains]->(p), (o)-[:Contains]->(q) WHERE (p)<-[:Fits]-(q) RETURN o.name, p.name, q.name",
      "MATCH (o:Order) RETURN o.name, count { (o)-[:Contains]->(:Product) }, count { (o)-[:Contains]->()-[:Has]->() }",
      "MATCH (o:Order)-[:Contains]->(p) RETURN o.name, p.name, count { (p)<-[:Contains]-() }, count { (p)--() }, count { (p)-[:Has]->() }",
      "MATCH (o:Order) WHERE exists { (o)-[:Contains]->(p:Product)-[:Has]->(q:Product) WHERE q.name = 'wheel' } RETURN o.name",
      "MATCH (o:Order) RETURN o.name, size([(o)-[:Contains]->(p:Product) | p.name])",
      "MATCH (o:Order)-[:Contains]->(p) RETURN o.name, p.name, size([(p)-[:Has]->(q) | q.name])",
      "MATCH (o:Order)-[:Contains]->(p)-[:Has]->(q)-[:Has]->(s), path = shortestPath((o)-[*]->(s)) RETURN o.name, length(path)",
      "MATCH (o:Order)-[:Contains]->(p)-[:Has]->(q)-[:Has]->(s), path = shortestPath((p)-[:Has*]->(s)) RETURN p.name, length(path)",
      "MATCH (o:Order)-[:Contains]->(p)-[:Has]->(q), path = allShortestPaths((o)-[*..4]-(q)) RETURN o.name, q.name, length(path)",
      "MATCH (o:Order)-[:Contains]->(p)-[:Has]->(q), path = shortestPath((q)<-[*]-(o)) RETURN o.name, length(path)",
      "MATCH (o:Order)-[:Contains]->(p) WITH p MATCH (p)-[r]->(q) RETURN p.name, type(r), q.name",
      "MATCH (o:Order)-[:Contains]->(p) WITH DISTINCT p MATCH (p)<-[r]-(q) RETURN p.name, type(r), q.name",
      "MATCH (o:Order)-[:Contains]->(p) MATCH (p)<-[:Contains]-(x) RETURN o.name, p.name, x.name",
      "MATCH (o:Order)-[:Contains]->(p) MATCH (p)-[r:Has]->(q) WITH r MATCH (a)-[r]->(b) RETURN a.name, b.name",
      "MATCH (o:Order)-[:Contains]->(p) CALL { WITH p MATCH (p)-[:Has]->(q) RETURN q } RETURN p.name, q.name",
      "MATCH (o:Order)-[:Contains]->(p)-[r:Has]->(q) RETURN startNode(r).name, endNode(r).name, labels(q), type(r)",
      "MATCH (o:Order)-[:Contains]->(p) WITH id(p) AS i MATCH (x) WHERE id(x) = i RETURN x.name",
      "MATCH (o:Order)-[:Contains]->(p) WITH elementId(p) AS i MATCH (x:Product) WHERE elementId(x) = i RETURN x.name",
      "MATCH (o:Order)-[:Contains]->(p) WITH id(p) AS i MATCH (x:Product)-[:Has]->(q) WHERE id(x) = i RETURN x.name, q.name",
      "MATCH (o:Order)-[:Contains]->(p) WITH id(p) AS i MATCH path = (x:Product)-[:Has]->(q)-[:Has]->(s) WHERE id(x) = i RETURN x.name, length(path), s.name",
      "MATCH (o:Order)-[:Contains]->(p) WITH collect(id(p)) AS ids UNWIND ids AS i MATCH (x:Product)-[:Has]->(q) WHERE id(x) = i RETURN x.name, q.name",
      "MATCH (o:Order)-[:Contains]->(p) WITH p.name AS name MATCH (o2:Order)-[:Contains]->(q {name: name}) RETURN o2.name, q.name",
      "MATCH (o:Order)-[:Contains]->(p) RETURN DISTINCT labels(p), p.name ORDER BY p.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:Has]->(q) RETURN DISTINCT q.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:Has]->(q)-[:Has]->(s) WITH DISTINCT o, s RETURN o.name, s.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:Fits]-(q)-[:Has]->(s:Product) WITH DISTINCT o, s RETURN o.name, s.name",
      "MATCH (o:Order)-[:Contains]->(p)<-[:Contains]-(o2) WITH DISTINCT o, o2 RETURN o.name, o2.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:Has]->(q {name: 'wheel'})<-[:Has]-(p2) WITH DISTINCT o, p2 RETURN o.name, p2.name",
      "MATCH (o:Order)-[*2]->(q) WITH DISTINCT o, q RETURN o.name, q.name",
      "MATCH (o:Order)-[*3]-(q) WITH DISTINCT o, q RETURN o.name, q.name",
      "MATCH (o:Order)-[:Contains]->{1,1}(p)-[:Has]->{1,2}(q) RETURN o.name, q.name",
      "MATCH (o:Order)-[:Contains]->(p:Order|Product) RETURN o.name, p.name",
      "MATCH (o:Order)-[:Contains]->(p) WHERE p:Product RETURN o.name, p.name",
      "MATCH (o:Order)-[:Contains]->(p) CALL path.expand(p, 'Has>', '', 1, 2) YIELD path RETURN p.name, length(path)",
      "MATCH (o:Order) CALL path.expand(o, '', '', 1, 3) YIELD path RETURN o.name, length(path)",
      "MATCH (o:Order) CALL path.subgraphNodes(o, {maxLevel: 3}) YIELD node RETURN o.name, node.name",
      "MATCH (o:Order)-[:Contains]->(p) CALL path.subgraphNodes(p, {relationshipFilter: 'Has>', maxLevel: 3}) YIELD node RETURN p.name, node.name",
      "MATCH (o:Order)-[:Contains]->(p) CALL path.spanningTree(p, {relationshipFilter: 'Has>', maxLevel: 3}) YIELD path RETURN p.name, length(path)",
      "MATCH (o:Order)-[:Contains]->(p) CALL neighbors.tohop(p, 'Has>', 2) YIELD node RETURN p.name, node.name",
      "MATCH (o:Order)-[:Contains]->(p) RETURN p.name, node.degree(p, 'Has>'), node.degree(p)",
      "MATCH (o:Order)((m)-[r:Contains|Has]->(n)){1,3}(q:Product) RETURN o.name, q.name, [k IN n | k.name], size(r)",
      "MATCH (o)((m)-[r:Contains|Has]->(n)){1,3}(q:Product {name: 'spoke'}) WHERE o.name STARTS WITH 'o' RETURN o.name, [k IN n | k.name]",
      "MATCH (o)((m)-->(n)){2,3}(q:Product {name: 'spoke'}) WHERE o.name STARTS WITH 'o' RETURN o.name, [k IN n | k.name]",
      "MATCH (q:Product {name: 'spoke'})((m)<-[r:Contains|Has]-(n)){1,3}(o) WHERE o.name STARTS WITH 'o' RETURN o.name, [k IN n | k.name]",
      "MATCH (o:Order)-[:Contains]->(p)((m)-[r:Has]->(n) WHERE m.name <> n.name){1,2}(q) RETURN o.name, q.name, [k IN m | k.name]",
      "MATCH path = (o:Order)((m)-[r:Contains]->(n)-[s:Has]->(k)){1}(q) RETURN length(path), [x IN nodes(path) | x.name]",
      "MATCH (o:Order)((m)-[r:Contains]->(n) WHERE n.name <> o.name)+(q) RETURN o.name, q.name", };

  private static final String[] ALGORITHMS = {
      "MATCH (o:Order {name: 'o1'})-[:Contains]->(b {name: 'bike'})-[:Has]->(w)-[:Has]->(s) CALL algo.dijkstra(o, s, '', 'weight') YIELD path RETURN length(path) AS v",
      "MATCH (o:Order {name: 'o1'})-[:Contains]->(b {name: 'bike'})-[:Has]->(w)-[:Has]->(s) CALL algo.dijkstra(b, s, 'Has', 'weight') YIELD path RETURN length(path) AS v",
      "MATCH (o:Order {name: 'o1'})-[:Contains]->(b {name: 'bike'})-[:Has]->(w)-[:Has]->(s) CALL algo.allSimplePaths(o, s, '', 5) YIELD path RETURN length(path) AS v",
      "MATCH (o:Order {name: 'o1'})-[:Contains]->(b {name: 'bike'})-[:Has]->(w)-[:Has]->(s) CALL algo.allSimplePaths(b, s, 'Has', 5) YIELD path RETURN length(path) AS v",
      "MATCH (o:Order {name: 'o1'})-[:Contains]->(b {name: 'bike'})-[:Has]->(w)-[:Has]->(s) CALL algo.bfs(o, '', 'OUT', 4) YIELD node RETURN node.name AS v",
      "MATCH (o:Order {name: 'o1'})-[:Contains]->(b {name: 'bike'})-[:Has]->(w)-[:Has]->(s) CALL algo.bfs(b, 'Has', 'OUT', 4) YIELD node RETURN node.name AS v",
      "MATCH (o:Order {name: 'o1'})-[:Contains]->(b {name: 'bike'})-[:Has]->(w)-[:Has]->(s) CALL algo.dfs(o, '', 'OUT', 4) YIELD node RETURN node.name AS v",
      "MATCH (o:Order {name: 'o1'})-[:Contains]->(b {name: 'bike'})-[:Has]->(w)-[:Has]->(s) CALL algo.bellmanford(o, s, '', 'weight') YIELD path RETURN length(path) AS v",
      "MATCH (o:Order {name: 'o1'})-[:Contains]->(b {name: 'bike'})-[:Has]->(w)-[:Has]->(s) CALL algo.astar(o, s, '', 'weight') YIELD path RETURN length(path) AS v",
      "MATCH (o:Order {name: 'o1'})-[:Contains]->(b {name: 'bike'})-[:Has]->(w)-[:Has]->(s) CALL algo.kshortestpaths(o, s, 2, '', 'weight') YIELD path RETURN length(path) AS v",
      "MATCH (o:Order {name: 'o1'})-[:Contains]->(b {name: 'bike'})-[:Has]->(w)-[:Has]->(s) CALL algo.randomWalk(o, 1) YIELD path RETURN length(path) AS v",
      "CALL algo.pagerank() YIELD node, score RETURN node.name AS v, score",
      "CALL algo.wcc() YIELD node, componentId RETURN count(DISTINCT componentId) AS v",
      "CALL algo.betweenness() YIELD node, score RETURN node.name AS v, score",
      "CALL algo.closeness() YIELD node, score RETURN node.name AS v, score",
      "CALL algo.triangleCount() YIELD node, triangles RETURN node.name AS v, triangles",
      "CALL algo.mst('', 'weight') YIELD source, target RETURN source.name AS v, target.name AS w",
      "CALL algo.longestPath() YIELD node, distance RETURN node.name AS v, distance", };

  private static final String[] SQL = {
      "SELECT name, out('Contains').name AS a FROM Order",
      "SELECT name, out('Contains').out('Has').name AS a FROM Order",
      "SELECT name, out('Contains').in('Has').size() AS a FROM Order",
      "SELECT name, out('Contains').both('Has').name AS a FROM Order",
      "SELECT name, out().size() AS a, both().size() AS b, outE().size() AS c FROM Order",
      "SELECT name, out('Contains').outE('Has').inV().name AS a FROM Order",
      "SELECT name FROM (TRAVERSE out() FROM Order)",
      "SELECT name FROM (TRAVERSE out('Contains'), out('Has') FROM Order MAXDEPTH 2)",
      "SELECT name FROM (TRAVERSE out() FROM Order STRATEGY BREADTH_FIRST)",
      "MATCH {type: Order, as: o}-Contains->{as: p} RETURN o.name AS a, p.name AS b",
      "MATCH {type: Order, as: o}-Contains->{as: p}-Has->{as: q} RETURN o.name AS a, p.name AS b, q.name AS c",
      "MATCH {type: Order, as: o}-Contains->{as: p, where: (name = 'car')} RETURN o.name AS a, p.name AS b",
      "MATCH {type: Order, as: o}-Contains->{as: p}<-Contains-{as: x} RETURN o.name AS a, p.name AS b, x.name AS c",
      "MATCH {type: Order, as: o}-Contains->{as: p}<-Fits-{as: x} RETURN o.name AS a, p.name AS b, x.name AS c",
      "MATCH {type: Order, as: o}.out('Contains'){as: p}.out('Has'){as: q, while: ($depth < 3)} RETURN o.name AS a, q.name AS b",
      "MATCH {type: Order, as: o}.outE('Contains').inV(){as: p}.outE('Has'){as: e}.inV(){as: q} RETURN o.name AS a, q.name AS c",
      "MATCH {type: Order, as: o}-Contains->{as: p}, NOT {as: p}-Fits->{} RETURN o.name AS a, p.name AS b",
      "MATCH {type: Order, as: o}-Contains->{as: p}, {as: p}-Fits->{as: q}, {as: o}-Contains->{as: q} RETURN o.name AS a, p.name AS b, q.name AS c",
      "MATCH {type: Order, as: o}-Contains->{as: p}-Has->{as: q, optional: true} RETURN o.name AS a, q.name AS b",
      "MATCH {type: Order, as: o}-Contains->{as: p} RETURN count(*) AS a",
      "SELECT expand(shortestPath((SELECT FROM Order WHERE name = 'o1'), (SELECT expand(out('Contains').out('Has').out('Has')) FROM Order WHERE name = 'o1' LIMIT 1)))",
      "SELECT expand(shortestPath((SELECT FROM Order WHERE name = 'o1'), (SELECT expand(out('Contains').out('Has').out('Has')) FROM Order WHERE name = 'o1' LIMIT 1), 'OUT'))",
      "SELECT expand(shortestPath((SELECT FROM Order WHERE name = 'o1'), (SELECT expand(out('Contains').out('Has').out('Has')) FROM Order WHERE name = 'o1' LIMIT 1), 'OUT', ['Contains', 'Has']))",
      "SELECT expand(shortestPath((SELECT expand(out('Contains').out('Has').out('Has')) FROM Order WHERE name = 'o1' LIMIT 1), (SELECT expand(out('Contains')) FROM Order WHERE name = 'o1' LIMIT 1), 'IN'))",
      "SELECT expand(dijkstra((SELECT FROM Order WHERE name = 'o1'), (SELECT expand(out('Contains').out('Has').out('Has')) FROM Order WHERE name = 'o1' LIMIT 1), 'weight'))",
      "SELECT expand(astar((SELECT FROM Order WHERE name = 'o1'), (SELECT expand(out('Contains').out('Has').out('Has')) FROM Order WHERE name = 'o1' LIMIT 1), 'weight'))", };

  /** Queries for the database that holds the destination of the edges, when their type is bidirectional: the vertices of the other are not local. */
  private static final String[] CYPHER_FROM_DESTINATION = {
      "MATCH (p:Product)<-[:Contains]-(o:Order) RETURN o.name, p.name",
      "MATCH (p:Product)<-[:Contains]-(o) RETURN o.name, p.name",
      "MATCH (o:Order)-[:Contains]->(p:Product) RETURN o.name, p.name",
      "MATCH (o)-[r:Contains]->(p) RETURN o.name, p.name, type(r), r.weight",
      "MATCH (o:Order {name: 'o1'})-[:Contains]->(p:Product) RETURN p.name",
      "MATCH (o:Order)-[:Contains]->(p:Product {name: 'car'}) RETURN o.name",
      "MATCH (o:Order)-[:Contains]->(p:Product) WHERE o.name = 'o1' AND p.name = 'car' RETURN o.name, p.name",
      "MATCH (p:Product)-[:Contains]-(o) RETURN o.name, p.name",
      "MATCH (p:Product)<--(x) RETURN p.name, x.name",
      "MATCH (p:Product)--(x) RETURN p.name, x.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:Has]->(q) RETURN o.name, p.name, q.name",
      "MATCH (o:Order)-[:Contains]->(p:Product)-[:Has]->(q:Product) RETURN o.name, p.name, q.name",
      "MATCH (q:Product)<-[:Has]-(p)<-[:Contains]-(o:Order) RETURN o.name, p.name, q.name",
      "MATCH (o:Order)-[:Next]->(o2:Order)-[:Contains]->(p:Product) RETURN o.name, o2.name, p.name",
      "MATCH (p:Product)<-[:Contains]-(o)-[:Contains]->(p2) RETURN o.name, p.name, p2.name",
      "MATCH (p:Product)<-[:Contains]-(o)-[:Next]-(o2) RETURN o.name, p.name, o2.name",
      "MATCH (o:Order)-[:Contains]->(p:Product), (o)-[:Contains]->(p2:Product) RETURN o.name, p.name, p2.name",
      "MATCH (p:Product)-[:Fits]->(q), (o:Order)-[:Contains]->(q) RETURN o.name, p.name, q.name",
      "MATCH (o:Order)-[:Contains*1..2]->(p:Product) RETURN o.name, p.name",
      "MATCH (p:Product)<-[*1..2]-(o:Order) RETURN o.name, p.name",
      "MATCH path = (o:Order)-[:Contains]->(p:Product) RETURN length(path), [n IN nodes(path) | n.name]",
      "MATCH path = (o:Order)-[:Contains]->()-[:Has]->(q:Product) RETURN [n IN nodes(path) | n.name]",
      "MATCH path = (o:Order)-[:Next]->()-[:Contains]->(p:Product) RETURN nodes(path)[0].name, nodes(path)[1].name, nodes(path)[2].name",
      "MATCH path = (o:Order)-[:Contains]->(p:Product)-[:Has*1..2]->(q:Product) RETURN nodes(path)[0].name, nodes(path)[1].name, nodes(path)[-1].name, length(path)",
      "MATCH path = (o:Order)-[:Contains*1..1]->(p)-[:Has]->(q:Product) RETURN nodes(path)[0].name, nodes(path)[1].name, nodes(path)[2].name",
      "MATCH (o:Order)-[:Contains]->(p:Product)-[h:Has*1..2]->(q:Product) RETURN o.name, startNode(h[0]).name, endNode(h[-1]).name",
      "MATCH (o:Order)-[:Contains]->(p:Product)<-[:Contains]-(o2:Order) RETURN o.name, p.name, o2.name",
      "MATCH (o)-[:Contains]->(p:Product)<-[:Contains]-(o2) RETURN o.name, p.name, o2.name",
      "MATCH (x:Product {name: 'spoke'}) MATCH (o:Order)-[:Contains]->(p:Product)<-[:Contains]-(o2:Order) RETURN o.name, p.name, o2.name",
      "MATCH (x:Product {name: 'car'}) OPTIONAL MATCH (o:Order)-[:Contains]->(p:Product)<-[:Contains]-(o2:Order) RETURN o.name, p.name, o2.name",
      "MATCH (x:Product {name: 'spoke'}) MATCH (o:Order)-[:Next]->()-[:Contains]->()<-[:Contains]-(o2:Order) RETURN o.name, o2.name",
      "MATCH (x:Product {name: 'spoke'}) MATCH (o:Order)-[a:Contains]->(p)<-[b:Contains]-(o2:Order) WHERE o.name < o2.name RETURN a.weight + b.weight, p.name",
      "MATCH (p:Product) RETURN p.name, [path = (o)-[:Contains]->(p)-[:Has]->(q) | nodes(path)[0].name + nodes(path)[2].name]",
      "MATCH (p:Product) RETURN p.name, [(o:Order)-[c:Contains]->(p) WHERE o.name = 'o1' | c.weight]",
      "MATCH (q:Product {name: 'spoke'}) RETURN [path = (o:Order)-[:Contains]->()-[h:Has*]->(q) | nodes(path)[0].name + startNode(h[0]).name + endNode(h[-1]).name]",
      "MATCH (q:Product {name: 'wheel'}) RETURN [(o:Order)-[:Contains]->(p:Product) | o.name + p.name]",
      "MATCH (p:Product) OPTIONAL MATCH (o:Order)-[:Contains]->(p) RETURN p.name, o.name",
      "MATCH (p:Product) WHERE (p)<-[:Contains]-() RETURN p.name",
      "MATCH (p:Product) WHERE NOT (p)<-[:Contains]-() RETURN p.name",
      "MATCH (p:Product) WHERE (:Order {name: 'o2'})-[:Contains]->(p) RETURN p.name",
      "MATCH (p:Product) WHERE exists { (o:Order)-[:Contains]->(p) WHERE o.name = 'o2' } RETURN p.name",
      "MATCH (p:Product) RETURN p.name, count { (p)<-[:Contains]-() }, count { (:Order)-[:Contains]->(p) }, size([(o)-[:Contains]->(p) | o.name])",
      "MATCH (o:Order)-[:Contains]->(p:Product) RETURN count(*)",
      "MATCH ()-[r:Contains]->() RETURN count(r)",
      "MATCH (o:Order)-[:Contains]->(p:Product) RETURN o.name, count(p)",
      "MATCH (p:Product)<-[r:Contains]-(o) RETURN startNode(r).name, endNode(r).name, labels(o)",
      "MATCH (p:Product {name: 'bike'}), (q:Product {name: 'car'}), path = shortestPath((p)-[:Contains*]-(q)) RETURN length(path)",
      "MATCH (p:Product)<-[:Contains]-(o) WITH id(o) AS i MATCH (x) WHERE id(x) = i RETURN x.name",
      "MATCH (p:Product) WITH p.name AS name MATCH (o:Order)-[:Contains]->(q:Product {name: name}) RETURN o.name, q.name",
      "MATCH (p:Product) RETURN p.name, node.degree(p, '<Contains'), node.degree(p)",
      "MATCH (p:Product) RETURN p.name, [(o:Order)-[c:Contains WHERE c.weight = 1 AND o.name = 'o1']->(p) | o.name]",
      "MATCH (p:Product) RETURN p.name, [(o:Order)-[c:Contains]->(p WHERE o.name = 'o2') | o.name]",
      "MATCH (q:Product {name: 'wheel'}) RETURN [(o:Order)-[c:Contains]->(p:Product)-[:Has {weight: c.weight}]->(q) | o.name + p.name]",
      "MATCH (q:Product {name: 'wheel'}) RETURN [(o:Order)-[c:Contains]->(p:Product {name: CASE o.name WHEN 'o1' THEN 'bike' ELSE 'car' END})-[:Has]->(q) | o.name + p.name]",
      "MATCH (q:Product {name: 'wheel'}) RETURN [(o:Order {weight: c.nope})-[c:Contains]->(p:Product)-[:Has]->(q) | o.name + p.name], count { (:Order)-[:Contains]->()-[:Has]->(q) }",
      "MATCH (q:Product {name: 'spoke'}) RETURN [(o:Order)-[:Contains]->()-[:Has*]->(q) | o.name]",
      "MATCH (o:Order WHERE o.name = 'o1')-[:Contains]->(p:Product) RETURN o.name, p.name",
      "MATCH (o:Order WHERE o.name = 'o1')-[:Contains*1..2]->(p:Product) RETURN o.name, p.name",
      "MATCH (o:Order WHERE o.name = 'o1')-[:Contains]->(p:Product)-[:Has]->(q:Product) RETURN o.name, p.name, q.name",
      "MATCH (o:Order)-[:Contains]->(p:Product WHERE p.name = 'car')-[:Has]->(q:Product) RETURN o.name, p.name, q.name",
      "MATCH (x:Product {name: 'spoke'}) MATCH (o:Order WHERE o.name = 'o1')-[:Contains]->(p:Product) RETURN o.name, p.name",
      "MATCH (x:Product {name: 'spoke'}) MATCH (o:Order WHERE o.name = 'o1')-[:Contains]->(p:Product)-[:Has]->(q:Product) RETURN o.name, p.name, q.name",
      "MATCH (x:Product {name: 'spoke'}) OPTIONAL MATCH (o:Order WHERE o.name = 'o1')-[:Contains]->(p:Product) RETURN o.name, p.name",
      "MATCH (o:Order WHERE o.name = 'o1')-[:Contains]->(p:Product)<-[:Contains]-(o2:Order WHERE o2.name = 'o2') RETURN o.name, p.name, o2.name",
      "MATCH (x:Product {name: 'spoke'}) MATCH (o:Order WHERE o.name = 'o1')-[:Contains]->(p:Product)<-[:Contains]-(o2:Order WHERE o2.name = 'o2') RETURN o.name, p.name, o2.name",
      "MATCH (x:Product {name: 'spoke'}) MATCH (o:Order)-[a:Contains]->(p:Product)<-[b:Contains {weight: a.weight}]-(o2:Order) RETURN o.name, p.name, o2.name",
      "MATCH (x:Product {name: 'spoke'}) MATCH (o:Order)-[a:Contains]->(p:Product WHERE a.weight = 1)<-[b:Contains]-(o2:Order) RETURN o.name, p.name, o2.name",
      "MATCH (x:Product {name: 'spoke'}) MATCH (o:Order)-[a:Contains]->(p:Product)<-[b:Contains WHERE b.weight = a.weight]-(o2:Order) RETURN o.name, p.name, o2.name",
      "MATCH (x:Product {name: 'spoke'}) MATCH (o:Order)-[a:Contains]->(p:Product {name: CASE a.weight WHEN 1 THEN 'car' END})<-[b:Contains]-(o2:Order) RETURN o.name, p.name, o2.name",
      "MATCH (x:Product {name: 'spoke'}) MATCH (o:Order)-[a:Contains]->(p:Product)<-[b:Contains]-(o2:Order WHERE o2.name < o.name) RETURN o.name, p.name, o2.name",
      "MATCH (x:Product {name: 'spoke'}) MATCH (o:Order)-[h:Next|Contains*2..2]->(p:Product)<-[:Contains]-(o2:Order {name: 'o1'}) RETURN o.name, startNode(h[0]).name, endNode(h[-1]).name",
      "MATCH (o:Order)-[h:Next|Contains*2..2]->(p:Product)<-[:Contains]-(o2:Order {name: 'o1'}) RETURN o.name, startNode(h[0]).name, endNode(h[-1]).name",
      "WITH 1 AS seed MATCH (o:Order)-[a:Contains]->(p:Product {weight: a.nope})<-[b:Contains]-(o2:Order) RETURN o.name UNION ALL MATCH (x:Product) RETURN x.name AS `o.name`",
      "WITH 1 AS seed MATCH (o:Order)-[a:Contains]->(p:Product {name: CASE o.name WHEN 'o1' THEN 'car' END})<-[b:Contains]-(o2:Order) RETURN o.name, p.name, o2.name",
      "WITH 1 AS seed MATCH (o:Order)-[a:Contains {weight: p.nope}]->(p:Product)<-[b:Contains]-(o2:Order) RETURN o.name UNION ALL MATCH (x:Product) RETURN x.name AS `o.name`",
      "WITH 1 AS seed MATCH (o:Order)-[a:Contains]->(p:Product {name: CASE o.name WHEN 'o1' THEN 'car' END}) RETURN o.name, p.name",
      "WITH 1 AS seed MATCH (o:Order)-[:Contains]->(p:Product {name: CASE o.name WHEN 'o1' THEN 'bike' ELSE 'car' END}) RETURN o.name, p.name",
      "WITH 1 AS seed MATCH (o:Order)-[a:Contains]->(p:Product)-[:Has {weight: a.weight}]->(q:Product) RETURN o.name, p.name, q.name",
      "WITH 1 AS seed OPTIONAL MATCH (o:Order)-[a:Contains]->(p:Product)-[:Has {weight: a.weight}]->(q:Product) RETURN o.name, p.name, q.name",
      "MATCH (x:Product) MATCH (o:Order)-[:Contains]->(p:Product {name: x.name}) RETURN o.name, p.name",
      "MATCH (x:Product {name: 'spoke'}), (o)-[:Contains]->(p) RETURN x.name, o.name, p.name",
      "MATCH (x:Product {name: 'spoke'}), (o)-[:Contains]->(p:Product) RETURN x.name, o.name, p.name",
      "MATCH (x:Product {name: 'spoke'}), (o)-[:Contains]->(p)-[:Has]->(q) RETURN x.name, o.name, p.name, q.name",
      "MATCH (x:Product {name: 'spoke'}), (a)-[:Has]->(b)<-[:Has]-(c) RETURN x.name, a.name, b.name, c.name",
      "MATCH (o:Order)((m)-[r:Contains|Has]->(n)){1,3}(q:Product) RETURN o.name, q.name, [k IN m | k.name], size(r)",
      "MATCH (o:Order)((m)-[r:Contains|Has]->(n)){1,3}(q:Product {name: 'spoke'}) RETURN o.name, [k IN n | k.name]",
      "MATCH (q:Product)((m)<-[r:Has|Contains]-(n)){1,3}(o:Order) RETURN o.name, q.name, [k IN n | k.name]",
      "MATCH path = (o:Order)((m)-[r:Contains]->(n)-[s:Has]->(k)){1}(q:Product) RETURN length(path), [x IN nodes(path) | x.name]",
      "MATCH (o:Order)((m)-[r:Contains]->(n) WHERE n.name <> o.name)+(q:Product) RETURN o.name, q.name", };

  private static final String[] SQL_FROM_DESTINATION = {
      "SELECT name, in('Contains').name AS a, inE('Contains').size() AS b FROM Product",
      "SELECT name, both().size() AS a, bothE().size() AS b, in().size() AS c FROM Product",
      "SELECT name, inE('Contains').outV().name AS a, inE('Contains').weight AS b FROM Product",
      "SELECT name, in('Contains').out('Contains').name AS a FROM Product",
      "SELECT name FROM (TRAVERSE in('Contains') FROM Product)",
      "MATCH {type: Product, as: p}<-Contains-{as: o} RETURN o.name AS a, p.name AS b",
      "MATCH {type: Product, as: p}<-Contains-{as: o}-Contains->{as: q} RETURN o.name AS a, p.name AS b, q.name AS c",
      "MATCH {type: Product, as: p}<-Contains-{as: o, where: (name = 'o2')} RETURN o.name AS a, p.name AS b",
      "MATCH {type: Product, as: p}, NOT {as: p}<-Contains-{} RETURN p.name AS a", };

  private Database one;
  private Database orders;
  private Database products;

  @BeforeEach
  void setUp() {
    FileUtils.deleteRecursively(new File(ROOT));
    one = new DatabaseFactory(ROOT + "/one").create();
    orders = new DatabaseFactory(ROOT + "/orders").create();
    products = new DatabaseFactory(ROOT + "/products").create();
    ordersSchema(one);
    productsSchema(one);
    ordersSchema(orders);
    productsSchema(products);
    DatabaseLinks.createUnidirectional(orders, "products");

    one.transaction(() -> {
      final RID[] p = products(one);
      orders(one, p[0], p[1]);
    });
    final RID[][] p = new RID[1][];
    products.transaction(() -> p[0] = products(products));
    orders.transaction(() -> orders(orders, DatabaseLinks.newRID(orders, "products", p[0][0]), DatabaseLinks.newRID(orders, "products", p[0][1])));
  }

  @AfterEach
  void tearDown() {
    for (final Database database : new Database[] { one, orders, products })
      if (database != null && database.isOpen())
        database.drop();
    FileUtils.deleteRecursively(new File(ROOT));
  }

  @Test
  void cypherAnswersAsOverOneDatabase() {
    assertSameAnswers("opencypher", CYPHER);
  }

  @Test
  void sqlAnswersAsOverOneDatabase() {
    assertSameAnswers("sql", SQL);
  }

  /**
   * The documented limitations of the patterns (concepts/database-links.adoc in arcadedb-docs): a pattern starts from the vertices of the
   * database the query runs on. A query that stops failing here is a limitation overcome: move it to {@link #CYPHER} and update the page.
   */
  @Test
  void patternsStartInTheDatabaseOfTheQuery() {
    // No vertex of the source database leads to these edges
    assertThat(answer(orders, "opencypher", "MATCH (p:Product)-[:Has]->(q) RETURN p.name, q.name")).isEmpty();
    assertThat(answer(orders, "opencypher", "MATCH (a)-[:Has]->(b) RETURN a.name, b.name")).isEmpty();
    // An undirected hop starts from its local end when the other one has a type of the linked database only, and from the first otherwise
    final String fromTheProduct = "MATCH (p:Product)-[:Contains]-(o) RETURN o.name, p.name";
    assertThat(answer(orders, "opencypher", fromTheProduct)).isEqualTo(answer(one, "opencypher", fromTheProduct)).hasSize(3);
    orders.getSchema().createVertexType("Product");
    assertThat(answer(orders, "opencypher", fromTheProduct)).isEmpty();
    // An undirected hop is matched from its source end only, not from both
    final String undirected = "MATCH (a)-[:Contains]-(b) RETURN a.name, b.name";
    assertThat(answer(one, "opencypher", undirected)).hasSize(6);
    assertThat(answer(orders, "opencypher", undirected)).containsExactly("o1 | bike | ", "o1 | car | ", "o2 | car | ");
    // From the linked vertex itself the edges of both databases are found
    assertThat(answer(orders, "opencypher", "MATCH (o:Order {name: 'o1'})-[:Contains]->(p) WITH p MATCH (p)-[:Contains]-(o) RETURN p.name, o.name"))
        .containsExactly("bike | o1 | ", "car | o1 | ", "car | o2 | ");
  }

  /** An edge the linked database stores towards this one is found from the linked vertex, never from the local one. */
  @Test
  void anEdgeStoredInTheLinkedDatabaseIsNotSeenFromTheLocalVertex() {
    products.getSchema().buildEdgeType().withName("SoldBy").withBidirectional(false).create();
    DatabaseLinks.createUnidirectional(products, "orders");
    final RID[] o1 = new RID[1];
    orders.transaction(() -> o1[0] = orders.query("sql", "SELECT FROM Order WHERE name = 'o1'").next().getIdentity().get());
    products.transaction(() -> products.query("sql", "SELECT FROM Product WHERE name = 'bike'").next().getVertex().get().modify()
        .newEdge("SoldBy", DatabaseLinks.newRID(products, "orders", o1[0])));

    assertThat(answer(orders, "opencypher", "MATCH (o:Order)-[:Contains]->(p)-[:SoldBy]->(x) RETURN p.name, x.name")).containsExactly("bike | o1 | ");
    assertThat(answer(orders, "opencypher", "MATCH (o:Order)<-[:SoldBy]-(p) RETURN p.name")).isEmpty();
  }

  /** The SQL of the documentation page. */
  @Test
  void edgesAcrossTheLinkAreCreatedWithSql() {
    final RID[] wheel = new RID[1];
    products.transaction(() -> wheel[0] = products.query("sql", "SELECT FROM Product WHERE name = 'wheel'").next().getIdentity().get());
    final RID linked = DatabaseLinks.newRID(orders, "products", wheel[0]);
    orders.command("sql", "CREATE EDGE TYPE Likes UNIDIRECTIONAL");
    orders.transaction(() -> orders.command("sql", "CREATE EDGE Likes FROM (SELECT FROM Order WHERE name = 'o2') TO " + linked));
    assertThat(answer(orders, "opencypher", "MATCH (o:Order)-[:Likes]->(p) RETURN o.name, p.name")).containsExactly("o2 | wheel | ");
    // A bidirectional type writes the incoming edges of the linked vertex, which takes a link in that direction too
    assertThatThrownBy(() -> orders.transaction(
        () -> orders.command("sql", "CREATE EDGE Next FROM (SELECT FROM Order WHERE name = 'o2') TO " + linked))).isInstanceOf(RuntimeException.class);
    assertThat(answer(orders, "opencypher", "MATCH (o:Order {name: 'o2'})-[:Next]->(p) RETURN p.name")).isEmpty();
  }

  /** An algorithm numbers the vertices of one database: over the edges into another it answers as over one graph, or it is refused. */
  @Test
  void algorithmsNeverIgnoreTheLinkedVertices() {
    final List<String> wrong = new ArrayList<>();
    for (final String query : ALGORITHMS) {
      final List<String> expected = answer(one, "opencypher", query);
      final List<String> actual = answer(orders, "opencypher", query);
      if (expected.isEmpty() || expected.getFirst().startsWith("ERROR"))
        wrong.add("proves nothing: " + query + " " + expected);
      else if (!expected.equals(actual) && !actual.toString().contains("Graph algorithms work on the vertices of one database"))
        wrong.add(query + "\n    one database: " + expected + "\n    linked:       " + actual);
    }
    assertThat(wrong).as(String.join("\n", wrong)).isEmpty();

    final String bellmanFord = "SELECT expand(bellmanFord((SELECT FROM Order WHERE name = 'o1'), (SELECT expand(out('Contains').out('Has').out('Has')) FROM Order WHERE name = 'o1' LIMIT 1), 'weight'))";
    assertThat(answer(one, "sql", bellmanFord)).hasSize(4);
    assertThat(answer(orders, "sql", bellmanFord).toString()).contains("Graph algorithms work on the vertices of one database");
  }

  /** The target has types of its own under the names the source has too: neither schema may stand for the other. */
  @Test
  void answersAreTheSameWhenBothDatabasesHaveTheTypes() {
    productsSchema(orders);
    assertSameAnswers("opencypher", CYPHER);
    assertSameAnswers("sql", SQL);
    // Vertices of the source under the names of the target's type change the statistics the planner orders the hops by
    for (final Database database : new Database[] { one, orders })
      database.transaction(() -> {
        final Vertex a = database.newVertex("Product").set("name", "localA").save();
        final Vertex b = database.newVertex("Product").set("name", "localB").save();
        a.newEdge("Has", b, "weight", 1);
      });
    assertSameAnswers("opencypher", CYPHER);
    assertSameAnswers("sql", SQL);
  }

  /** Edges of a bidirectional type are stored on both sides: either database answers as the graph kept in one does. */
  @Test
  void answersAreTheSameFromBothDatabasesWhenTheEdgesAreBidirectional() {
    for (final Database database : new Database[] { one, orders })
      database.transaction(() -> database.command("sql", "DELETE FROM Contains").close());
    for (final Database database : new Database[] { one, orders }) {
      database.getSchema().dropType("Contains");
      database.getSchema().createEdgeType("Contains");
    }
    DatabaseLinks.createUnidirectional(products, "orders");
    connect(one, name -> vertex(one, name));
    connect(orders, name -> DatabaseLinks.newRID(orders, "products", vertex(products, name)));

    assertSameAnswers("opencypher", CYPHER);
    assertSameAnswers("sql", SQL);
    assertSameAnswers(one, products, "opencypher", CYPHER_FROM_DESTINATION);
    assertSameAnswers(one, products, "sql", SQL_FROM_DESTINATION);

    // Both ends of the path are in the other database: it is walked from its middle
    final String path = "MATCH path = (o:Order)-[:Contains]->(p:Product)<-[:Contains]-(o2:Order) RETURN length(path)";
    assertThat(answer(one, "opencypher", path)).hasSize(2);
    assertThat(answer(products, "opencypher", path)).isEqualTo(answer(one, "opencypher", path));
  }

  private static RID vertex(final Database database, final String name) {
    final RID[] result = new RID[1];
    database.transaction(() -> {
      for (final String type : new String[] { "Order", "Product" })
        if (result[0] == null && database.getSchema().existsType(type))
          try (final ResultSet rs = database.query("sql", "SELECT FROM " + type + " WHERE name = ?", name)) {
            if (rs.hasNext())
              result[0] = rs.next().getIdentity().get();
          }
    });
    return result[0];
  }

  private static void connect(final Database database, final Function<String, RID> products) {
    for (final String[] edge : new String[][] { { "o1", "bike" }, { "o1", "car" }, { "o2", "car" } }) {
      final RID source = vertex(database, edge[0]);
      final RID destination = products.apply(edge[1]);
      database.transaction(() -> database.lookupByRID(source, true).asVertex().modify().newEdge("Contains", destination, "weight", 1));
    }
  }

  /** A view holds the vertices of its own database only, so it cannot answer for a database with links. */
  @Test
  void anAnalyticalViewDoesNotDropTheLinkedVertices() {
    final GraphAnalyticalView view = GraphAnalyticalView.builder(orders).withName("all").build();
    try {
      assertSameAnswers("opencypher", CYPHER);
      assertSameAnswers("sql", SQL);
    } finally {
      view.drop();
    }
  }

  private void assertSameAnswers(final String language, final String[] queries) {
    assertSameAnswers(one, orders, language, queries);
  }

  static void assertSameAnswers(final Database one, final Database orders, final String language, final String[] queries) {
    final List<String> different = new ArrayList<>();
    for (final String query : queries) {
      final List<String> expected = answer(one, language, query);
      final List<String> actual = answer(orders, language, query);
      if (expected.isEmpty() || expected.getFirst().startsWith("ERROR"))
        different.add("proves nothing: " + query + " " + expected);
      else if (!expected.equals(actual))
        different.add(query + "\n    one database: " + expected + "\n    linked:       " + actual);
    }
    assertThat(different).as(String.join("\n", different)).isEmpty();
  }

  static List<String> answer(final Database database, final String language, final String query) {
    final List<String> rows = new ArrayList<>();
    try {
      database.transaction(() -> {
        rows.clear();
        for (final Result row : database.query(language, query).stream().toList()) {
          final StringBuilder text = new StringBuilder();
          if (row.isElement())
            text.append(row.<Object>getProperty("name")).append(" | ").append(row.<Object>getProperty("weight"));
          else for (final String name : row.getPropertyNames())
            text.append(text(row.getProperty(name), query.contains("IN nodes(path)"))).append(" | ");
          rows.add(text.toString());
        }
      });
    } catch (final Exception e) {
      return List.of("ERROR " + e);
    }
    rows.sort(null);
    return rows;
  }

  /**
   * The order of a list of neighbours is the one of the edge lists, which the two layouts fill alike but for the incoming side. The one of
   * what a path holds is part of the answer.
   */
  private static String text(final Object value, final boolean ordered) {
    if (value instanceof Collection<?> values) {
      final List<String> sorted = new ArrayList<>();
      for (final Object v : values)
        sorted.add(text(v, ordered));
      if (!ordered)
        sorted.sort(null);
      return sorted.toString();
    }
    return String.valueOf(value);
  }

  private static void ordersSchema(final Database database) {
    database.getSchema().createVertexType("Order");
    database.getSchema().buildEdgeType().withName("Contains").withBidirectional(false).create();
    database.getSchema().createEdgeType("Next");
  }

  private static void productsSchema(final Database database) {
    database.getSchema().createVertexType("Product");
    database.getSchema().createEdgeType("Has");
    database.getSchema().buildEdgeType().withName("Fits").withBidirectional(false).create();
  }

  private static RID[] products(final Database database) {
    final MutableVertex bike = database.newVertex("Product").set("name", "bike").save();
    final MutableVertex car = database.newVertex("Product").set("name", "car").save();
    final MutableVertex wheel = database.newVertex("Product").set("name", "wheel").save();
    final MutableVertex spoke = database.newVertex("Product").set("name", "spoke").save();
    bike.newEdge("Has", wheel, "weight", 1);
    car.newEdge("Has", wheel, "weight", 1);
    wheel.newEdge("Has", spoke, "weight", 1);
    bike.newEdge("Fits", car, "weight", 1);
    return new RID[] { bike.getIdentity(), car.getIdentity() };
  }

  private static void orders(final Database database, final RID bike, final RID car) {
    final MutableVertex o1 = database.newVertex("Order").set("name", "o1").save();
    final MutableVertex o2 = database.newVertex("Order").set("name", "o2").save();
    o1.newEdge("Contains", bike, "weight", 1);
    o1.newEdge("Contains", car, "weight", 1);
    o2.newEdge("Contains", car, "weight", 1);
    o1.newEdge("Next", o2, "weight", 1);
  }
}
