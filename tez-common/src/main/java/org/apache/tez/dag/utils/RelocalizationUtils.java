/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.tez.dag.utils;

import java.io.IOException;
import java.net.URI;
import java.net.URL;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;

import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.tez.common.ReflectionUtils;

import com.google.common.collect.Lists;

@InterfaceAudience.Private
public final class RelocalizationUtils {

  private RelocalizationUtils() {}

  public static List<URL> processAdditionalResources(Map<String, URI> additionalResources,
      Configuration conf, String destDir) throws IOException {
    if (additionalResources == null || additionalResources.isEmpty()) {
      return Collections.emptyList();
    }

    List<URL> urls = Lists.newArrayListWithCapacity(additionalResources.size());

    for (Entry<String, URI> lrEntry : additionalResources.entrySet()) {
      Path dFile = downloadResource(lrEntry.getKey(), lrEntry.getValue(), conf, destDir);
      urls.add(dFile.toUri().toURL());
    }
    return urls;
  }

  public static void addUrlsToClassPath(List<URL> urls) {
    ReflectionUtils.addResourcesToSystemClassLoader(urls);
  }

  /** Validate all names up front, so callers can reject before mutating state. */
  public static void validateDestNames(Collection<String> destNames) {
    if (destNames == null) {
      return;
    }
    for (String destName : destNames) {
      validateDestName(destName);
    }
  }

  private static Path downloadResource(String destName, URI uri, Configuration conf, String destDir)
      throws IOException {
    validateDestName(destName);
    FileSystem fs = FileSystem.get(uri, conf);
    Path cwd = new Path(destDir);
    Path dFile = new Path(cwd, destName);
    Path srcPath = new Path(uri);
    fs.copyToLocalFile(srcPath, dFile);
    return dFile.makeQualified(FileSystem.getLocal(conf).getUri(), cwd);
  }

  /**
   * Validate a resource name used as a path relative to the AM working directory.
   * Relative subdirectories such as {@code lib/foo.jar} are allowed; anything that could
   * resolve outside the working directory is rejected. The checks are purely lexical, so
   * they behave the same on every platform.
   */
  static void validateDestName(String destName) {
    if (destName == null || destName.isEmpty()) {
      throw new IllegalArgumentException("Resource name must not be empty");
    }
    // '\\' is a separator on Windows, ':' introduces a URI scheme or drive letter
    // (e.g. "file:..", "C:evil.jar"), and a null character ('\0') would end the path
    // early if it reached native code.
    if (destName.indexOf('\\') >= 0 || destName.indexOf(':') >= 0 || destName.indexOf('\0') >= 0) {
      throw new IllegalArgumentException("Resource name contains illegal characters: " + destName);
    }
    if (destName.startsWith("/")) {
      throw new IllegalArgumentException("Resource name must not be absolute: " + destName);
    }
    for (String segment : destName.split("/", -1)) {
      if (segment.isEmpty() || segment.equals(".") || segment.equals("..")) {
        throw new IllegalArgumentException(
            "Resource name must be a normalized relative path: " + destName);
      }
    }
  }
}
