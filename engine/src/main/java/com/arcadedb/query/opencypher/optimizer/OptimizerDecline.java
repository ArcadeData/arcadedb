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
package com.arcadedb.query.opencypher.optimizer;

/**
 * Why {@link CypherOptimizer#optimize()} has no plan for a statement the gate accepted, which then runs on the legacy step path
 * (#15724). One constant per "no plan" exit: the PR that teaches the optimizer the shape deletes its constant (#15593).
 */
public enum OptimizerDecline {
  /** A variable's labels, merged over its occurrences, are a set no operator represents (#6322). */
  UNREPRESENTABLE_LABEL_SET,
  /** The pattern names no node: MATCH (:A)-[:R]->(:B). */
  NO_NAMED_NODE,
  /** A WHERE no row satisfies, in a pattern with no named node to plan the empty answer on (#15432). */
  NO_ROWS_WITHOUT_NAMED_NODE,
  /** No labelled node to start a pattern without relationships from (#11904). */
  NO_ANCHOR,
  /** A relationship component whose every node is unlabelled (#11904). */
  NO_COMPONENT_ANCHOR,
  /** A label disjunction lands on a node that is not the anchor, and no edge index seed binds it (#6482). */
  LABEL_DISJUNCTION_OFF_ANCHOR,
  /** An unlabelled node in a component the plan would start from a scan of a whole label (#11904). */
  UNLABELLED_NODE_FROM_LABEL_SCAN
}
