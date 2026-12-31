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
package com.arcadedb.engine;

import java.util.List;

/**
 * What a component does when {@link TransactionManager} writes its pages from a WAL entry: a replicated one, or one of the database's own
 * WAL replayed while it opens. A component returns its listener from {@link Component#getPageApplyListener()}; files that must learn of
 * an entry together return the same instance. The state of an entry is kept by the caller, never by the listener (issue #15587).
 * <p>
 * The pages of an entry become visible one by one: what must not be seen before the whole entry is there waits for {@link #entryApplied}.
 */
public interface PageApplyListener {
  /**
   * A replicated entry with pages of this listener is about to be applied: called once, before its first page is written, when a
   * component with such a page {@link Component#announcesPageApply() announces} it. Never called for the replay of the database's own
   * WAL, which runs before anything can read. Paired with one {@link #replicatedApplyConcluded()}, so it must not throw.
   */
  default void replicatedApplyStarted() {
  }

  /**
   * A page was written and is visible. Not called for a page that was skipped.
   *
   * @param page        the page as written
   * @param sameVersion whether the page already had this version: a repair that may change the bytes and not the version
   */
  default void pageApplied(final MutablePage page, final boolean sameVersion) {
  }

  /** Whether {@link #entryApplied} receives the pages. The images are kept until the whole entry is applied, so only ask when needed. */
  default boolean needsAppliedPages() {
    return false;
  }

  /**
   * Every page of the entry was applied. Called once, if at least one page of this listener was, and not when the apply failed.
   *
   * @param pages    the pages applied, in the order of the entry: the listener may reorder them in place. An immutable empty list when
   *                 {@link #needsAppliedPages()} is false
   * @param recovery whether this is the replay of the database's own WAL
   */
  default void entryApplied(final List<MutablePage> pages, final boolean recovery) {
  }

  /** The rank of this listener among those of an entry in the calls of {@link #entryApplied}: the lower first, equals as first met. */
  default int applyOrder() {
    return 0;
  }

  /**
   * Ends {@link #replicatedApplyStarted()}, after the last page is published and {@link #entryApplied} returned, or after the apply
   * failed. Must not throw.
   */
  default void replicatedApplyConcluded() {
  }
}
