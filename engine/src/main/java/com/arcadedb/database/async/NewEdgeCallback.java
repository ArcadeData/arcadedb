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
package com.arcadedb.database.async;

import com.arcadedb.graph.Edge;
import com.arcadedb.utility.ExcludeFromJacocoGeneratedReport;

/**
 * Called on an asynchronous worker, inside its open batch. Usually that is the worker that created the edge; a bidirectional edge
 * between committed vertices routed to two different workers is reported by the worker of its destination, once the edge is committed
 * and in the lists of both vertices, hence after the batch that created it has ended (issue #15856). An edge that is rolled back with
 * that batch is never reported.
 * <p>
 * A record the calling worker's batch created is not committed yet and is visible only to that worker until the batch commits: an
 * asynchronous operation the callback issues on such a record ({@code newEdge} with it as an endpoint, {@code updateRecord},
 * {@code deleteRecord}) runs on this same worker for that reason (issue #15486). Every other operation is routed as usual, by the
 * buckets of its records. A pending record handed to another thread, or to another worker, cannot be used from there before its batch
 * commits.
 */
@ExcludeFromJacocoGeneratedReport
public interface NewEdgeCallback {
  void call(Edge newEdge, boolean createdSourceVertex, boolean createdDestinationVertex);
}
