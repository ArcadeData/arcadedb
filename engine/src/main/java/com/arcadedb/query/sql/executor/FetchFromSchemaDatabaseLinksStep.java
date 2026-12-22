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
package com.arcadedb.query.sql.executor;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.DatabaseLinks.DatabaseLink;

/**
 * Backs {@code SELECT FROM schema:databaseLinks}, the links of the database to other databases (issue #15819). A link to a database the
 * caller may not access is left out, the rule the other listings follow for a type the caller may not read.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class FetchFromSchemaDatabaseLinksStep extends AbstractFetchFromSchemaListStep {
  public FetchFromSchemaDatabaseLinksStep(final CommandContext context) {
    super(context);
  }

  @Override
  protected void fetchListing(final CommandContext context) {
    final DatabaseInternal database = context.getDatabase();
    for (final DatabaseLink link : DatabaseLinks.list(database)) {
      if (!DatabaseLinks.isVisible(database, link))
        continue;
      final ResultInternal r = new ResultInternal(database);
      result.add(r);
      r.setProperty("name", link.name());
      r.setProperty("id", link.id());
      r.setProperty("database", link.database());
      r.setProperty("available", DatabaseLinks.isAvailable(database, link));

      context.setVariable("current", r);
    }
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);
    String result = spaces + "+ FETCH DATABASE METADATA LINKS";
    if (context.isProfiling())
      result += " (" + getCostFormatted() + ")";
    return result;
  }
}
