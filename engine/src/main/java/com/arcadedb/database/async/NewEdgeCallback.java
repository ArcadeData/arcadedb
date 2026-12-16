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
 * Called on the asynchronous worker that created the edge, inside its open batch: the edge, and the vertices the call created, are
 * not committed yet and are visible only to that worker until the batch commits. An asynchronous operation the callback issues on
 * them ({@code newEdge}, {@code updateRecord}, {@code deleteRecord}) runs on this same worker for that reason (issue #15486); handed
 * to another thread, they cannot be used from there before the batch commits.
 */
@ExcludeFromJacocoGeneratedReport
public interface NewEdgeCallback {
  void call(Edge newEdge, boolean createdSourceVertex, boolean createdDestinationVertex);
}
