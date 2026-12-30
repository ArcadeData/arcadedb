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
package com.arcadedb.schema;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.NodeLocalFiles;
import com.arcadedb.engine.PaginatedComponentFile;
import com.arcadedb.log.LogManager;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FileUtils;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.logging.Level;

/**
 * The files of the external-property buckets a database keeps outside its own directory, under
 * {@code <arcadedb.externalPropertyBucketPath>/<directory name of the database>}, for a database that is NOT open: they go with
 * the directory of the database wherever it is renamed or deleted, or a database created or restored under the same name finds them
 * and does not open (issues #16271 and #16272).
 * <p>
 * The setting does not say where the files of a database are: it can have changed since they were created, and the directory it names
 * now can hold those of another database with the same name. So an open database writes the directories its files are in to
 * {@link #RECORD_FILE_NAME}, in its own directory, and only these are looked in. A file there is taken for one of the database when its
 * schema declares the bucket and the database directory has no file for it. And nothing is moved or deleted in a directory the
 * database is not allowed to use, see {@link GlobalConfiguration#checkDatabaseStorageDirectory(String, String)}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class ExternalBucketFiles {
  /** Node-local, see {@link NodeLocalFiles}: not part of a backup or of a snapshot. */
  public static final  String RECORD_FILE_NAME = "external-buckets.json";
  private static final String DIRECTORIES      = "directories";
  private static final String BUCKET_EXTENSION = "." + LocalBucket.BUCKET_EXT;

  private ExternalBucketFiles() {
  }

  /** The files outside {@code databaseDirectory} that belong to the closed database in it. */
  public static List<File> list(final File databaseDirectory) {
    final Set<File> recorded = recordedDirectories(databaseDirectory);
    final File configured = recorded == null ? directoryOf(databaseDirectory, databaseDirectory.getAbsoluteFile().getName()) : null;
    if (configured == null && (recorded == null || recorded.isEmpty()))
      return Collections.emptyList();

    final Set<String> declared = declaredBuckets(databaseDirectory);
    if (declared.isEmpty())
      return Collections.emptyList();
    for (final File file : bucketFiles(databaseDirectory))
      declared.remove(componentName(file));

    if (recorded == null) {
      // LAST OPENED BY A VERSION THAT KEPT NO RECORD: NOTHING TELLS THESE FROM THE FILES OF ANOTHER DATABASE WITH THE SAME NAME
      final List<File> unclaimed = declaredFiles(configured, declared);
      if (!unclaimed.isEmpty())
        LogManager.instance().log(ExternalBucketFiles.class, Level.WARNING,
            "The files %s may be external buckets of database '%s', but nothing says they are not of another one: they are left where they are",
            null, unclaimed, databaseDirectory);
      return Collections.emptyList();
    }

    final List<File> result = new ArrayList<>();
    for (final File directory : recorded)
      // A DATABASE DIRECTORY RENAMED BY HAND CAN HAVE LEFT ITS OLD NAME TO ANOTHER DATABASE
      if (directory.getName().equals(databaseDirectory.getAbsoluteFile().getName())
          && !isInDirectory(directory, databaseDirectory.getPath()) && directory.isDirectory() && isAllowed(directory, databaseDirectory))
        result.addAll(declaredFiles(directory, declared));
    return result;
  }

  /**
   * Records that the database in {@code databaseDirectory} has external buckets in {@code directories}, none for a database that has
   * them all in its own.
   */
  static void record(final File databaseDirectory, final Set<File> directories) throws IOException {
    final File file = new File(databaseDirectory, RECORD_FILE_NAME);
    if (directories.isEmpty()) {
      Files.deleteIfExists(file.toPath());
      return;
    }
    final JSONArray paths = new JSONArray();
    for (final File directory : directories)
      paths.put(directory.getAbsolutePath());
    FileUtils.atomicWriteSharedFile(file, new JSONObject().put(DIRECTORIES, paths).toString());
  }

  /** The directories recorded for the database in {@code databaseDirectory}, null when there is no record that can be read. */
  static Set<File> recordedDirectories(final File databaseDirectory) {
    final File file = new File(databaseDirectory, RECORD_FILE_NAME);
    if (!file.isFile())
      return null;
    try {
      final JSONArray paths = new JSONObject(FileUtils.readFileAsString(file)).getJSONArray(DIRECTORIES);
      final Set<File> result = new TreeSet<>();
      for (int i = 0; i < paths.length(); i++)
        result.add(new File(paths.getString(i)));
      return result;
    } catch (final IOException | RuntimeException e) {
      LogManager.instance().log(ExternalBucketFiles.class, Level.WARNING, "Cannot read '%s'", e, file);
      return null;
    }
  }

  /** Removes the record from a database that came from elsewhere, an archive: what it names is not where its files are. */
  public static void forget(final File databaseDirectory) throws IOException {
    Files.deleteIfExists(new File(databaseDirectory, RECORD_FILE_NAME).toPath());
  }

  /** As {@link #rename(List, String)}, for a database whose directory has already been renamed to {@code renamedDirectory}. */
  public static List<File> rename(final List<File> files, final File renamedDirectory) throws IOException {
    return rename(files, renamedDirectory, new TreeSet<>());
  }

  /** @param directories where files of the database already are under the new name */
  private static List<File> rename(final List<File> files, final File renamedDirectory, final Set<File> directories) throws IOException {
    final Set<File> both = new TreeSet<>(directories);
    for (final File file : files) {
      directories.add(renamedDirectoryOf(file, renamedDirectory.getName()));
      both.add(file.getAbsoluteFile().getParentFile());
    }
    both.addAll(directories);
    // WHILE THE FILES MOVE THE RECORD NAMES BOTH PLACES, FOR completeRename() TO FIND THE ONES A CRASH LEFT BEHIND
    record(renamedDirectory, both);
    final List<File> moved = rename(files, renamedDirectory.getName());
    record(renamedDirectory, directories);
    return moved;
  }

  /**
   * Finishes a {@link #rename(List, File)} the process did not live to finish: moves the files still under the former name of the
   * database in {@code renamedDirectory}, a directory renamed by this code and not by hand. They are left when a database has that name
   * again, since they may be its own.
   */
  public static void completeRename(final File renamedDirectory) throws IOException {
    final Set<File> recorded = recordedDirectories(renamedDirectory);
    if (recorded == null)
      return;
    final Set<File> directories = new TreeSet<>();
    final List<File> files = new ArrayList<>();
    final Set<String> declared = declaredBuckets(renamedDirectory);
    for (final File file : bucketFiles(renamedDirectory))
      declared.remove(componentName(file));
    for (final File directory : recorded)
      if (directory.getName().equals(renamedDirectory.getName()))
        directories.add(directory);
      else if (directory.isDirectory() && isAllowed(directory, renamedDirectory)) {
        final List<File> left = declaredFiles(directory, declared);
        if (left.isEmpty())
          continue;
        if (new File(renamedDirectory.getAbsoluteFile().getParentFile(), directory.getName()).exists())
          LogManager.instance().log(ExternalBucketFiles.class, Level.WARNING,
              "The files %s may be external buckets of the removed database '%s', but there is a database with that name again: they are left where they are",
              null, left, renamedDirectory);
        else
          files.addAll(left);
      }
    if (!files.isEmpty())
      rename(files, renamedDirectory, directories);
  }

  /**
   * Whether {@code files}, external buckets an open has found in {@code directory}, may be of another database with the same name: the
   * database had its files in {@code recorded}, not there, and they were not moved, since one is still in its place or the place cannot
   * be looked at.
   */
  static boolean isContested(final File directory, final List<File> files, final Set<File> recorded) {
    for (final File known : recorded)
      if (FileUtils.isSameFile(known, directory))
        return false;
    final Set<String> names = new HashSet<>();
    for (final File file : files)
      names.add(componentName(file));
    return mayHold(recorded, names);
  }

  /** Whether the file of a bucket in {@code names} is in one of {@code directories}, or can be, since one cannot be looked at. */
  static boolean mayHold(final Set<File> directories, final Set<String> names) {
    if (names.isEmpty())
      return false;
    for (final File directory : directories) {
      // LISTED ONCE FOR ALL THE NAMES: THIS RUNS AT EVERY SAVE OF THE SCHEMA
      final String[] entries = directory.list();
      if (entries == null) {
        // ONLY A DIRECTORY KNOWN TO BE GONE, FROM A PLACE THAT IS THERE, HAS NO FILES: ONE THAT CANNOT BE LISTED MAY HAVE THEM
        if (!directory.getParentFile().isDirectory() || !Files.notExists(directory.toPath()))
          return true;
      } else
        for (final String entry : entries)
          if (entry.endsWith(BUCKET_EXTENSION) && names.contains(componentName(new File(directory, entry))))
            return true;
    }
    return false;
  }

  private static File renamedDirectoryOf(final File file, final String newName) {
    return new File(file.getAbsoluteFile().getParentFile().getParentFile(), newName);
  }

  private static List<File> declaredFiles(final File directory, final Set<String> declared) {
    final List<File> result = new ArrayList<>();
    for (final File file : bucketFiles(directory))
      if (declared.contains(componentName(file)))
        result.add(file);
    return result;
  }

  /**
   * Moves {@code files}, of a database whose directory is being renamed to {@code newName}, beside the directory they are in, under
   * that name: {@link #delete(File)} of the renamed directory then finds them. All or none.
   *
   * @return where the files are now, in the same order
   */
  public static List<File> rename(final List<File> files, final String newName) throws IOException {
    final List<File> moved = new ArrayList<>(files.size());
    try {
      for (final File file : files) {
        final File directory = renamedDirectoryOf(file, newName);
        Files.createDirectories(directory.toPath());
        final File target = new File(directory, file.getName());
        Files.move(file.toPath(), target.toPath());
        moved.add(target);
      }
    } catch (final IOException | RuntimeException e) {
      for (int i = 0; i < moved.size(); i++)
        try {
          Files.move(moved.get(i).toPath(), files.get(i).toPath());
        } catch (final IOException putBack) {
          e.addSuppressed(putBack);
        }
      deleteEmptyDirectories(moved);
      throw e;
    }
    deleteEmptyDirectories(files);
    return moved;
  }

  /** Deletes {@code files} and the directories they leave empty. What cannot be deleted is logged and returned. */
  public static List<File> delete(final List<File> files) {
    final List<File> left = new ArrayList<>();
    for (final File file : files)
      try {
        Files.deleteIfExists(file.toPath());
      } catch (final IOException e) {
        left.add(file);
        LogManager.instance().log(ExternalBucketFiles.class, Level.WARNING,
            "Cannot delete file '%s' of an external bucket: delete it by hand, or a database created with the same name may not open", e,
            file);
      }
    deleteEmptyDirectories(files);
    return left;
  }

  /** Deletes the files outside {@code databaseDirectory} that belong to the closed database in it. Called before that directory goes. */
  public static List<File> delete(final File databaseDirectory) {
    return delete(list(databaseDirectory));
  }

  /**
   * Refuses to put the closed database in {@code incoming} under {@code target} when files left there by another database would be
   * loaded with it: the ones in the external directory of that name with the file id or the name of a component of the incoming one.
   *
   * @param replaced the files that are about to go with the database being replaced
   *
   * @throws IOException naming the files in the way
   */
  public static void checkNoneInTheWay(final File incoming, final File target, final List<File> replaced) throws IOException {
    final File directory = directoryOf(incoming, target.getAbsoluteFile().getName());
    // INSIDE THE TARGET THE FILES ARE THE TARGET'S OWN: THEY GO WITH IT WHEN IT IS REPLACED, AND WHEN IT IS NOT THE MOVE REFUSES IT
    // ALSO THROUGH A LINK
    if (directory == null || !directory.isDirectory() || isInDirectory(directory, target.getPath())
        || FileUtils.isInsideDirectory(directory.getPath(), target.getPath()))
      return;

    final Set<String> goingAway = new HashSet<>();
    for (final File file : replaced)
      goingAway.add(file.getAbsolutePath());

    final Set<String> names = new HashSet<>();
    final Set<Integer> ids = new HashSet<>();
    final File[] components = incoming.listFiles();
    if (components != null)
      for (final File file : components) {
        final int id = fileId(file);
        if (id > -1) {
          ids.add(id);
          names.add(componentName(file));
        }
      }

    final List<String> inTheWay = new ArrayList<>();
    for (final File file : bucketFiles(directory))
      if (!goingAway.contains(file.getAbsolutePath()) && (ids.contains(fileId(file)) || names.contains(componentName(file))))
        inTheWay.add(file.getName());
    if (inTheWay.isEmpty())
      return;

    Collections.sort(inTheWay);
    throw new IOException("Directory '" + directory + "', where '" + GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.getKey()
        + "' keeps the external buckets of database '" + target.getName() + "', holds files that do not belong to the database being replaced: "
        + String.join(", ", inTheWay) + ". The new copy of the database would not open with them: move them away and try again");
  }

  /**
   * Refuses to replace the database in {@code databaseDirectory} while a directory its external buckets were recorded in cannot be
   * listed and one of them is found nowhere: its files would be left there, and the new copy would load them once the volume is back.
   * A mount point can be there without its volume, so a missing directory is not taken for a deleted one.
   *
   * @throws IOException naming the directories
   */
  public static void checkReachable(final File databaseDirectory) throws IOException {
    final Set<File> recorded = recordedDirectories(databaseDirectory);
    if (recorded == null || recorded.isEmpty())
      return;
    final Set<String> notFound = declaredBuckets(databaseDirectory);
    for (final File file : bucketFiles(databaseDirectory))
      notFound.remove(componentName(file));
    final List<String> unreachable = new ArrayList<>();
    for (final File directory : recorded)
      if (directory.list() == null)
        unreachable.add(directory.getPath());
      else
        for (final File file : bucketFiles(directory))
          notFound.remove(componentName(file));
    if (!unreachable.isEmpty() && !notFound.isEmpty())
      throw new IOException("The external buckets " + new TreeSet<>(notFound) + " of database '" + databaseDirectory.getName()
          + "' are kept in " + unreachable + ", which cannot be read: make the volume available and try again. If it is lost, delete '"
          + new File(databaseDirectory, RECORD_FILE_NAME) + "' to replace the database without it");
  }

  /** Whether {@code file} is in {@code directory}, or in a directory inside it. */
  public static boolean isInDirectory(final File file, final String directory) {
    return file.toPath().toAbsolutePath().normalize().startsWith(Path.of(directory).toAbsolutePath().normalize());
  }

  /** Whether a database in {@code databaseDirectory} may have files in {@code directory}, one of its external buckets. */
  public static boolean isAllowed(final File directory, final File databaseDirectory) {
    try {
      GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.checkDatabaseStorageDirectory(directory.getAbsoluteFile().getParent(),
          databaseDirectory.getAbsolutePath());
      return true;
    } catch (final SecurityException e) {
      LogManager.instance().log(ExternalBucketFiles.class, Level.WARNING,
          "The files of the external buckets in '%s' are left where they are: %s", null, directory, e.getMessage());
      return false;
    }
  }

  /** Where the database in {@code databaseDirectory} finds its external buckets once named {@code name}, null for its own directory. */
  private static File directoryOf(final File databaseDirectory, final String name) {
    final ContextConfiguration configuration = new ContextConfiguration();
    final File file = new File(databaseDirectory, LocalDatabase.CONFIGURATION_FILE_NAME);
    if (file.isFile())
      try {
        // AS LocalDatabase.open() READS IT, THE SETTINGS THE FILE DOES NOT HAVE FALLING BACK TO THE GLOBAL ONES
        configuration.fromJSON(FileUtils.readFileAsString(file), "configuration of database '" + databaseDirectory.getName() + "'");
      } catch (final IOException | RuntimeException e) {
        LogManager.instance().log(ExternalBucketFiles.class, Level.WARNING,
            "Cannot read '%s': the server value of '%s' is used to look for the external buckets of the database", e, file,
            GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.getKey());
      }
    final String root = configuration.getValueAsString(GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH);
    if (root == null || root.isBlank())
      return null;
    final File directory = new File(root.trim(), name);
    // INSIDE THE DATABASE DIRECTORY THEY GO WITH IT
    return isInDirectory(directory, databaseDirectory.getPath()) ? null : directory;
  }

  private static Set<String> declaredBuckets(final File databaseDirectory) {
    for (final String fileName : new String[] { LocalSchema.SCHEMA_FILE_NAME, LocalSchema.SCHEMA_PREV_FILE_NAME }) {
      final File file = new File(databaseDirectory, fileName);
      if (!file.isFile() || file.length() == 0)
        continue;
      try {
        final Set<String> result = new HashSet<>();
        final JSONObject types = LocalSchema.parseSchemaJSON(FileUtils.readFileAsString(file)).getJSONObject(LocalSchema.TYPES);
        for (final String typeName : types.keySet()) {
          final JSONObject buckets = types.getJSONObject(typeName).getJSONObject("externalBuckets", null);
          if (buckets != null)
            for (final String primary : buckets.keySet())
              result.add(buckets.getString(primary));
        }
        return result;
      } catch (final IOException | RuntimeException e) {
        LogManager.instance().log(ExternalBucketFiles.class, Level.WARNING,
            "Cannot read '%s' to find the external buckets of the database: %s", null, file, e.getMessage());
      }
    }
    return new HashSet<>();
  }

  private static void deleteEmptyDirectories(final List<File> files) {
    final Set<File> directories = new HashSet<>();
    for (final File file : files)
      directories.add(file.getAbsoluteFile().getParentFile());
    for (final File directory : directories) {
      final String[] entries = directory.list();
      if (entries != null && entries.length == 0)
        FileUtils.deleteFile(directory);
    }
  }

  private static File[] bucketFiles(final File directory) {
    final File[] files = directory.listFiles((dir, name) -> name.endsWith(BUCKET_EXTENSION));
    return files != null ? files : new File[0];
  }

  /** The {@code Doc_0_ext} of {@code Doc_0_ext.7.65536.v2.bucket}. */
  private static String componentName(final File file) {
    final String[] parts = parts(file);
    return parts != null ? parts[0] : file.getName();
  }

  /** The {@code 7} of {@code Doc_0_ext.7.65536.v2.bucket}, or -1 when the file is not one of a component. */
  private static int fileId(final File file) {
    final String[] parts = parts(file);
    return parts != null ? Integer.parseInt(parts[1]) : -1;
  }

  /**
   * Name and id of a component file, {@code <name>.<id>.<page size>.v<version>.<extension>}: a name can hold dots, and the version is
   * not there before 21.10.2, see {@link PaginatedComponentFile}. Null for others.
   */
  private static String[] parts(final File file) {
    final String name = file.getName();
    int end = name.lastIndexOf('.');
    if (end < 1)
      return null;
    final int versionStart = name.lastIndexOf('.', end - 1);
    if (versionStart > 0 && name.charAt(versionStart + 1) == 'v')
      end = versionStart;
    // THE PAGE SIZE
    end = name.lastIndexOf('.', end - 1);
    if (end < 1)
      return null;
    final int idStart = name.lastIndexOf('.', end - 1);
    if (idStart < 1 || !name.substring(idStart + 1, end).matches("\\d{1,9}"))
      return null;
    return new String[] { name.substring(0, idStart), name.substring(idStart + 1, end) };
  }
}
