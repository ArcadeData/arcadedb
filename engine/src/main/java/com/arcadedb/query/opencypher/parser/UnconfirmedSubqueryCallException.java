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
package com.arcadedb.query.opencypher.parser;

import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.opencypher.ast.CypherStatement;

/**
 * The refusal of an {@code EXISTS}, {@code COUNT} or {@code COLLECT} subquery whose body holds no update clause but names a
 * function or a procedure no built-in answers (issue #13808). Such a name can be a {@code DEFINE FUNCTION} whose body writes
 * (issue #6418), so the body is refused either way; what the refusal says depends on what only the database knows. The
 * expression builder has no database, so it throws this, and {@link Cypher25AntlrParser}, which has one, answers the unknown
 * name when nothing answers it and this refusal as it is otherwise.
 * <p>
 * Always thrown, never a verdict that is kept: a statement that holds such a body is not parsed, so it is not cached, and a
 * function defined or dropped later is seen by the next parse.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
final class UnconfirmedSubqueryCallException extends CommandParsingException {
  private final transient CypherStatement body;

  UnconfirmedSubqueryCallException(final String message, final CypherStatement body) {
    super(message);
    this.body = body;
  }

  /** The body as parsed, whose {@code CALL} clauses are the procedure names to resolve. */
  CypherStatement getBody() {
    return body;
  }
}
