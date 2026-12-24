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
package com.arcadedb.index;

/**
 * An index build refused for what the caller asked or what the stored records hold, as opposed to one that failed: a definition
 * the index factory does not accept (an {@link InvalidIndexDefinitionException}: a full-text analyzer class that does not exist),
 * or a record whose key a {@code NULL_STRATEGY ERROR} index refuses (a {@link NullIndexKeyException}). The refusal is in the
 * build's cause chain, under this exception, which says which index was being built. A key type the index kind cannot hold (an
 * EMBEDDED property under LSM_TREE, a LIST under HASH) is refused by the index factory with this type itself, so a caller that
 * creates the sub-index directly gets the refusal too (issue #15439).
 * <p>
 * An {@link IndexException}, so every caller that catches the build's failure keeps catching it, and the cause chain is the build's
 * own. It exists because a build that failed (a tokenizer, a page that cannot be written) is a server fault and a build that was
 * refused is not, and the HTTP classifier tells them apart by type: it answers this one {@code 400}.
 */
public class IndexBuildRefusedException extends IndexException {
  /** The refusal as it is rebuilt from an answer on the wire, which carries its message only. */
  public IndexBuildRefusedException(final String s) {
    super(s);
  }

  public IndexBuildRefusedException(final String s, final Throwable e) {
    super(s, e);
  }
}
