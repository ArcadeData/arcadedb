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
package com.arcadedb.schema.trigger;

import com.arcadedb.database.Database;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.UserCodeNesting;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.CreatorScope;
import com.arcadedb.schema.Trigger;

/**
 * Executor for Java class-based triggers.
 * <p>
 * This executor loads a user-provided Java class that implements the {@link JavaTrigger} interface
 * and delegates execution to it. This is the fastest trigger option as it executes native Java code
 * without any parsing or interpretation overhead. It runs as the creator of the trigger, whoever fired it, see {@link CreatorScope}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class JavaClassTriggerExecutor implements TriggerExecutor {
  private final Trigger trigger;
  private final String triggerName;
  private final String className;
  private final JavaTrigger instance;

  /**
   * Create a new Java class trigger executor.
   *
   * @param trigger The trigger, whose action is the fully qualified name of the class to instantiate
   * @throws TriggerExecutionException if the class cannot be loaded or instantiated
   */
  public JavaClassTriggerExecutor(final Trigger trigger) {
    this.trigger = trigger;
    this.triggerName = trigger.getName();
    this.className = trigger.getActionCode();

    try {
      // Load the class without initializing it: only a JavaTrigger runs its static initializer
      final Class<?> clazz = Class.forName(className, false, JavaClassTriggerExecutor.class.getClassLoader());

      // Verify it implements JavaTrigger
      if (!JavaTrigger.class.isAssignableFrom(clazz)) {
        throw new TriggerExecutionException(
            "Class '" + className + "' must implement " + JavaTrigger.class.getName());
      }

      // Instantiate the class
      this.instance = (JavaTrigger) clazz.getDeclaredConstructor().newInstance();

    } catch (final ClassNotFoundException e) {
      throw new TriggerExecutionException(
          "Trigger class '" + className + "' not found. Make sure the class is on the classpath.", e);
    } catch (final NoSuchMethodException e) {
      throw new TriggerExecutionException(
          "Trigger class '" + className + "' must have a public no-argument constructor", e);
    } catch (final TriggerExecutionException e) {
      throw e;
    } catch (final Exception | LinkageError e) {
      throw new TriggerExecutionException(
          "Failed to instantiate trigger class '" + className + "': " + e.getMessage(), e);
    }
  }

  @Override
  public boolean execute(final Database database, final Record record, final Record oldRecord) {
    final int outerNesting = UserCodeNesting.enter(database, "Java trigger", triggerName);
    try (final CreatorScope scope = CreatorScope.openForTrigger(database, trigger.getCreator(), triggerName, true)) {
      scope.checkMayReceive(record);
      scope.checkMayReceive(oldRecord);
      return instance.execute(database, record, oldRecord);
    } catch (final UserCodeNesting.UserCodeNestingException e) {
      throw e;
    } catch (final Exception e) {
      LogManager.instance().log(this, TriggerFailures.logLevel(e),
          "Error executing Java trigger '%s' (class: %s): %s", e, triggerName, className, e.getMessage());
      throw new TriggerExecutionException(
          "Java trigger '" + triggerName + "' (class: " + className + ") failed: " + e.getMessage(), e);
    } finally {
      UserCodeNesting.exit(outerNesting);
    }
  }

  /**
   * Routes to {@link JavaTrigger#executeBeforeRead}, which is the RID-only hook - see
   * {@link TriggerExecutor#executeBeforeRead} for why that timing has no record to give.
   */
  @Override
  public boolean executeBeforeRead(final Database database, final RID rid) {
    final int outerNesting = UserCodeNesting.enter(database, "Java trigger", triggerName);
    // No record was read yet, so there is none to check the creator for: the class receives the RID alone
    try (final CreatorScope ignored = CreatorScope.openForTrigger(database, trigger.getCreator(), triggerName, true)) {
      return instance.executeBeforeRead(database, rid);
    } catch (final UserCodeNesting.UserCodeNestingException e) {
      throw e;
    } catch (final Exception e) {
      LogManager.instance().log(this, TriggerFailures.logLevel(e),
          "Error executing Java trigger '%s' (class: %s): %s", e, triggerName, className, e.getMessage());
      throw new TriggerExecutionException(
          "Java trigger '" + triggerName + "' (class: " + className + ") failed: " + e.getMessage(), e);
    } finally {
      UserCodeNesting.exit(outerNesting);
    }
  }

  @Override
  public void close() {
    // No resources to cleanup for Java executor
  }

  /**
   * Get the Java class name for this trigger.
   */
  public String getClassName() {
    return className;
  }

  /**
   * Get the loaded trigger instance.
   */
  public JavaTrigger getInstance() {
    return instance;
  }
}
