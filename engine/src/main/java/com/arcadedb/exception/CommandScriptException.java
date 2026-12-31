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
package com.arcadedb.exception;

/**
 * A failure of the caller's own script, in a language the engine runs as user code (JavaScript and the other
 * polyglot languages).
 * <p>
 * It extends {@link CommandExecutionException}, so the code that already handles a failure of a command keeps
 * handling it, and it adds the one thing the generic type could not say: the failure is the <b>caller's</b>. A
 * script that does not compile, or that fails while it runs, is a mistake of the caller, exactly like a SQL
 * statement that does not parse or a function that does not exist, and every protocol must report it as such
 * instead of as a server fault (issue #14073).
 * <p>
 * The engine raises it only for a failure the guest code raised itself. A failure of what the script called - a
 * Java exception of the database API, such as a duplicated key or a conflict to retry - and an internal error of
 * the engine, a cancellation or an exhausted resource stay a plain {@link CommandExecutionException}, which carries
 * the real failure as its cause: nothing the caller wrote in the script is wrong with them.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class CommandScriptException extends CommandExecutionException {
  public CommandScriptException(final String message) {
    super(message);
  }

  public CommandScriptException(final String message, final Throwable cause) {
    super(message, cause);
  }

  public CommandScriptException(final Throwable cause) {
    super(cause);
  }
}
