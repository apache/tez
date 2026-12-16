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
package org.apache.tez.client.registry.zookeeper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import org.apache.commons.io.IOUtils;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.imps.CuratorFrameworkState;
import org.apache.curator.framework.recipes.cache.ChildData;
import org.apache.curator.framework.recipes.cache.TreeCache;
import org.apache.curator.framework.recipes.cache.TreeCacheEvent;
import org.apache.curator.framework.recipes.cache.TreeCacheListener;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.registry.client.types.ServiceRecord;
import org.apache.hadoop.yarn.api.records.ApplicationId;
import org.apache.tez.client.registry.AMRecord;
import org.apache.tez.client.registry.AMRegistryClient;
import org.apache.tez.client.registry.AMRegistryUtils;
import org.apache.tez.dag.api.TezConfiguration;

import com.fasterxml.jackson.core.JsonParseException;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Curator/Zookeeper implementation of {@link AMRegistryClient}.
 */
@InterfaceAudience.Public
public final class ZkAMRegistryClient extends AMRegistryClient {
  private static final Logger LOG = LoggerFactory.getLogger(ZkAMRegistryClient.class);
  private static final Map<String, ZkAMRegistryClient> INSTANCES = new HashMap<>();

  private final Configuration conf;
  // Cache of known AMs
  private final ConcurrentHashMap<ApplicationId, AMRecord> amRecordCache = new ConcurrentHashMap<>();

  private CuratorFramework client;
  private TreeCache cache;
  private ZkRegistryListener listener;
  // Number of start() calls not yet matched by close(). The instance is shared by every TezClient of the
  // namespace, so the ZooKeeper client is opened by the first start() and closed by the last close().
  private int refCount = 0;

  private ZkAMRegistryClient(final Configuration conf) {
    this.conf = conf;
  }

  static {
    /*
     * Shutdown hook to close all open ZooKeeper clients.
     *
     * The relationship between TezClient and ZooKeeper is as follows:
     *   TezClient -> FrameworkClient (ZkFrameworkClient) -> ZkAMRegistryClient
     *
     * By design, the upstream application is not always expected to explicitly close the Tez client.
     * Connecting to an external session does not imply a strict lifecycle, unlike the classic YARN mode,
     * where closing the client also destroys the YARN application and its Application Master.
     *
     * As a result, this call path may not always be executed. Nevertheless, Tez attempts to proactively
     * shut down shared ZooKeeper clients via this shutdown hook to prevent resource leaks.
     */
    Runtime.getRuntime().addShutdownHook(new Thread(() -> {
      synchronized (ZkAMRegistryClient.class) {
        INSTANCES.values().forEach(ZkAMRegistryClient::closeZkClient);
      }
    }));
  }

  public static synchronized ZkAMRegistryClient getClient(final Configuration conf) {
    String namespace = conf.get(TezConfiguration.TEZ_AM_REGISTRY_NAMESPACE);
    ZkAMRegistryClient registry = INSTANCES.get(namespace);
    if (registry == null) {
      registry = new ZkAMRegistryClient(conf);
      INSTANCES.put(namespace, registry);
    }
    LOG.info("Returning tez AM registry ({}) for namespace '{}'", System.identityHashCode(registry), namespace);
    return registry;
  }

  /**
   * Deserializes a {@link ServiceRecord} from ZooKeeper data and converts it into an {@link AMRecord}
   * for caching.
   *
   * @param childData the ZooKeeper node data containing a serialized {@link ServiceRecord}
   * @return an {@link AMRecord} constructed from the deserialized {@link ServiceRecord}, or {@code null}
   * if no data is present
   * @throws IOException if the data cannot be deserialized into a {@link ServiceRecord}
   */
  public static AMRecord getAMRecord(final ChildData childData) throws IOException {
    // Not a leaf path. Only leaf path contains AMRecord.
    if (!childData.getPath().contains(ApplicationId.appIdStrPrefix)) {
      return null;
    }
    byte[] data = childData.getData();
    // only the path appeared, there is no data yet
    if (data.length == 0) {
      return null;
    }
    String value = new String(data, StandardCharsets.UTF_8);
    try {
      return AMRegistryUtils.jsonStringToRecord(value);
    } catch (JsonParseException e) {
      //Not a json AMRecord (SRV), could be some other data.
      LOG.warn("Non-json data received while de-serializing AMRecord: {}. Ignoring...", value);
      return null;
    }
  }

  /**
   * Starts this registry client, or only takes another reference to it if it is already started. Every call that
   * returns normally must be matched by one {@link #close()}.
   */
  public synchronized void start() throws Exception {
    if (refCount == 0) {
      ZkConfig zkConf = new ZkConfig(this.conf);
      client = zkConf.createCuratorFramework();
      cache = new TreeCache(client, zkConf.getZkNamespace());
      listener = new ZkRegistryListener();
      try {
        client.start();
        client.blockUntilConnected();
        cache.getListenable().addListener(listener);
        cache.start();
      } catch (Exception | Error e) {
        closeZkClient();
        throw e;
      }
    }
    refCount++;
  }

  @Override
  public AMRecord getRecord(ApplicationId appId) {
    AMRecord rec = amRecordCache.get(appId);
    // Return a copy.
    return rec == null ? null : new AMRecord(rec);
  }

  @Override
  public List<AMRecord> getAllRecords() {
    return amRecordCache.values().stream().map(AMRecord::new).collect(Collectors.toList());
  }

  /**
   * Releases one reference taken by {@link #start()}. The ZooKeeper client is closed when the last one is released.
   */
  @Override
  public synchronized void close() {
    if (refCount == 0) {
      return;
    }
    if (--refCount == 0) {
      closeZkClient();
    }
  }

  private synchronized void closeZkClient() {
    IOUtils.closeQuietly(cache);
    IOUtils.closeQuietly(client);
    cache = null;
    client = null;
    listener = null;
    refCount = 0;
    amRecordCache.clear();
  }

  @VisibleForTesting
  CuratorFramework getCuratorClient() {
    return client;
  }

  public synchronized boolean isInitialized() {
    return listener != null && listener.initialized;
  }

  /**
   * Callback listener for ZooKeeper events that updates the local cache
   * when child nodes under the monitored path change.
   */
  private class ZkRegistryListener implements TreeCacheListener {

    private volatile boolean initialized = false;

    @Override
    public void childEvent(final CuratorFramework clientParam, final TreeCacheEvent event) throws Exception {
      Preconditions.checkArgument(clientParam != null && clientParam.getState() == CuratorFrameworkState.STARTED,
          "Curator client is not started");

      ChildData childData = event.getData();
      switch (event.getType()) {
        case NODE_ADDED:
          if (isEmpty(childData)) {
            LOG.info("AppId allocated: {}", childData.getPath());
          } else {
            AMRecord amRecord = getAMRecord(childData);
            if (amRecord != null) {
              LOG.info("AM registered with data: {}. Notifying listeners.", amRecord);
              amRecordCache.put(amRecord.getApplicationId(), amRecord);
              notifyOnAdded(amRecord);
            }
          }
          break;
        case NODE_UPDATED:
          if (isEmpty(childData)) {
            throw new RuntimeException("AM updated with empty data");
          } else {
            AMRecord amRecord = getAMRecord(childData);
            if (amRecord != null) {
              LOG.info("AM updated data: {}. Notifying listeners.", amRecord);
              amRecordCache.put(amRecord.getApplicationId(), amRecord);
              notifyOnUpdated(amRecord);
            }
          }
          break;
        case NODE_REMOVED:
          if (isEmpty(childData)) {
            LOG.info("Unused AppId unregistered: {}", childData.getPath());
          } else {
            AMRecord amRecord = getAMRecord(childData);
            if (amRecord != null) {
              LOG.info("AM removed: {}. Notifying listeners.", amRecord);
              amRecordCache.remove(amRecord.getApplicationId(), amRecord);
              notifyOnRemoved(amRecord);
            }
          }
          break;
        case INITIALIZED:
          this.initialized = true;
        default:
          if (childData == null) {
            LOG.info("Ignored event {}", event.getType());
          } else {
            LOG.info("Ignored event {} for {}", event.getType(), childData.getPath());
          }
      }
    }

    private boolean isEmpty(ChildData childData) {
      return childData == null || childData.getData() == null || childData.getData().length == 0;
    }
  }
}
