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
  /**
   * A predicate on a part of the pattern that holds no node of the input rows may answer differently each time it is evaluated
   * ({@code rand()}, the clock): the steps evaluate it once per candidate of each input row, where a join would buffer its right side
   * once for every input row, or evaluate a key a second time above the join (#15778).
   */
  NON_DETERMINISTIC_PREDICATE_ON_A_FREE_PART,
  /**
   * The value of a dynamic label is no label, {@code (n:$(5))}, or its parameter is missing: the steps say so to the first row that
   * reaches the pattern, before they look for a vertex, and answer when no row does (#15593).
   */
  VALUE_THAT_IS_NO_LABEL,
  /**
   * A dynamic label reads the clock, a random value or the line of a LOAD CSV, {@code (n:$(toString(date())))}: only the run of the
   * statement tells it. The steps resolve it then and read its type, where a plan would read every vertex (#15593).
   */
  LABEL_KNOWN_ONLY_AS_IT_RUNS
}
