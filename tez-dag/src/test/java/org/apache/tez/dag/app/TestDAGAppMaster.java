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
package org.apache.tez.dag.app;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.DataOutput;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.security.Credentials;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.token.SecretManager;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.security.token.TokenIdentifier;
import org.apache.hadoop.thirdparty.protobuf.ByteString;
import org.apache.hadoop.util.Time;
import org.apache.hadoop.yarn.api.records.ApplicationAttemptId;
import org.apache.hadoop.yarn.api.records.ApplicationId;
import org.apache.hadoop.yarn.api.records.ContainerId;
import org.apache.hadoop.yarn.api.records.LocalResource;
import org.apache.hadoop.yarn.util.MonotonicClock;
import org.apache.hadoop.yarn.util.SystemClock;
import org.apache.tez.client.TezApiVersionInfo;
import org.apache.tez.common.Preconditions;
import org.apache.tez.common.TezCommonUtils;
import org.apache.tez.common.TezUtils;
import org.apache.tez.common.security.JobTokenIdentifier;
import org.apache.tez.common.security.JobTokenSecretManager;
import org.apache.tez.common.security.TokenCache;
import org.apache.tez.dag.api.DagTypeConverters;
import org.apache.tez.dag.api.NamedEntityDescriptor;
import org.apache.tez.dag.api.TezConfiguration;
import org.apache.tez.dag.api.TezConstants;
import org.apache.tez.dag.api.TezException;
import org.apache.tez.dag.api.TezUncheckedException;
import org.apache.tez.dag.api.UserPayload;
import org.apache.tez.dag.api.records.DAGProtos;
import org.apache.tez.dag.api.records.DAGProtos.AMPluginDescriptorProto;
import org.apache.tez.dag.api.records.DAGProtos.DAGPlan;
import org.apache.tez.dag.api.records.DAGProtos.PlanLocalResourcesProto;
import org.apache.tez.dag.api.records.DAGProtos.TezNamedEntityDescriptorProto;
import org.apache.tez.dag.api.records.DAGProtos.TezUserPayloadProto;
import org.apache.tez.dag.app.dag.DAGState;
import org.apache.tez.dag.app.dag.Vertex;
import org.apache.tez.dag.app.dag.impl.DAGImpl;
import org.apache.tez.dag.app.rm.TaskSchedulerManager;
import org.apache.tez.dag.records.TezDAGID;
import org.apache.tez.dag.records.TezVertexID;

import com.google.common.collect.BiMap;
import com.google.common.collect.HashBiMap;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

public class TestDAGAppMaster {

  private static final String TEST_KEY = "TEST_KEY";
  private static final String TEST_VAL = "TEST_VAL";
  private static final String TS_NAME = "TS";
  private static final String CL_NAME = "CL";
  private static final String TC_NAME = "TC";
  private static final String CLASS_SUFFIX = "_CLASS";
  private static final File TEST_DIR = new File(System.getProperty("test.build.data"),
      TestDAGAppMaster.class.getName()).getAbsoluteFile();

  @BeforeAll
  public static void setup() {
    FileUtil.fullyDelete(TEST_DIR);
    TEST_DIR.mkdirs();
  }

  @AfterAll
  public static void teardown() {
    FileUtil.fullyDelete(TEST_DIR);
  }

  @Test
  @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS)
  public void testInvalidSession() throws Exception {
    // AM should fail if not the first attempt and in session mode and
    // DAG recovery is disabled, otherwise the app can succeed without
    // finishing an in-progress DAG.
    ApplicationId appId = ApplicationId.newInstance(1, 1);
    ApplicationAttemptId attemptId = ApplicationAttemptId.newInstance(appId, 2);
    DAGAppMasterForTest dam = new DAGAppMasterForTest(attemptId, true);
    TezConfiguration conf = new TezConfiguration(false);
    conf.setBoolean(TezConfiguration.DAG_RECOVERY_ENABLED, false);
    dam.init(conf);
    dam.start();
    verify(dam.mockScheduler).setShouldUnregisterFlag();
    verify(dam.mockShutdown).shutdown();
    List<String> diags = dam.getDiagnostics();
    boolean found = false;
    for (String diag : diags) {
      if (diag.contains(DAGAppMaster.INVALID_SESSION_ERR_MSG)) {
        found = true;
        break;
      }
    }
    assertTrue(found, "Missing invalid session diagnostics");
    dam.stop();
  }

  @Test
  @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS)
  public void testPluginParsing() throws IOException {
    BiMap<String, Integer> pluginMap = HashBiMap.create();
    Configuration conf = new Configuration(false);
    conf.set("testkey", "testval");
    UserPayload defaultPayload = TezUtils.createUserPayloadFromConf(conf);

    List<TezNamedEntityDescriptorProto> entityDescriptors = new LinkedList<>();
    List<NamedEntityDescriptor> entities;

    // Test empty descriptor list, yarn enabled
    pluginMap.clear();
    entities = new LinkedList<>();
    PluginManager.parsePlugin(entities, pluginMap, null, true, false, defaultPayload);
    assertEquals(1, pluginMap.size());
    assertEquals(1, entities.size());
    assertTrue(pluginMap.containsKey(TezConstants.getTezYarnServicePluginName()));
    assertEquals(0, (int) pluginMap.get(TezConstants.getTezYarnServicePluginName()));
    assertEquals("testval",
        TezUtils.createConfFromUserPayload(entities.get(0).getUserPayload()).get("testkey"));

    // Test empty descriptor list, uber enabled
    pluginMap.clear();
    entities = new LinkedList<>();
    PluginManager.parsePlugin(entities, pluginMap, null, false, true, defaultPayload);
    assertEquals(1, pluginMap.size());
    assertEquals(1, entities.size());
    assertTrue(pluginMap.containsKey(TezConstants.getTezUberServicePluginName()));
    assertEquals(0, (int) pluginMap.get(TezConstants.getTezUberServicePluginName()));
    assertEquals("testval",
        TezUtils.createConfFromUserPayload(entities.get(0).getUserPayload()).get("testkey"));

    // Test empty descriptor list, yarn enabled, uber enabled
    pluginMap.clear();
    entities = new LinkedList<>();
    PluginManager.parsePlugin(entities, pluginMap, null, true, true, defaultPayload);
    assertEquals(2, pluginMap.size());
    assertEquals(2, entities.size());
    assertTrue(pluginMap.containsKey(TezConstants.getTezYarnServicePluginName()));
    assertEquals(0, (int) pluginMap.get(TezConstants.getTezYarnServicePluginName()));
    assertTrue(pluginMap.containsKey(TezConstants.getTezUberServicePluginName()));
    assertEquals(1, (int) pluginMap.get(TezConstants.getTezUberServicePluginName()));


    String pluginName = "d1";
    ByteBuffer bb = ByteBuffer.allocate(4);
    bb.putInt(0, 3);
    TezNamedEntityDescriptorProto d1 =
        TezNamedEntityDescriptorProto.newBuilder().setName(pluginName).setEntityDescriptor(
            DAGProtos.TezEntityDescriptorProto.newBuilder().setClassName("d1Class")
                .setTezUserPayload(
                    TezUserPayloadProto.newBuilder()
                        .setUserPayload(ByteString.copyFrom(bb)))).build();
    entityDescriptors.add(d1);

    // Test descriptor, no yarn, no uber
    pluginMap.clear();
    entities = new LinkedList<>();
    PluginManager.parsePlugin(entities, pluginMap, entityDescriptors, false, false, defaultPayload);
    assertEquals(1, pluginMap.size());
    assertEquals(1, entities.size());
    assertTrue(pluginMap.containsKey(pluginName));
    assertEquals(0, (int) pluginMap.get(pluginName));

    // Test descriptor, yarn and uber
    pluginMap.clear();
    entities = new LinkedList<>();
    PluginManager.parsePlugin(entities, pluginMap, entityDescriptors, true, true, defaultPayload);
    assertEquals(3, pluginMap.size());
    assertEquals(3, entities.size());
    assertTrue(pluginMap.containsKey(TezConstants.getTezYarnServicePluginName()));
    assertEquals(0, (int) pluginMap.get(TezConstants.getTezYarnServicePluginName()));
    assertTrue(pluginMap.containsKey(TezConstants.getTezUberServicePluginName()));
    assertEquals(1, (int) pluginMap.get(TezConstants.getTezUberServicePluginName()));
    assertTrue(pluginMap.containsKey(pluginName));
    assertEquals(2, (int) pluginMap.get(pluginName));
    entityDescriptors.clear();
  }


  @Test
  @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS)
  public void testParseAllPluginsNoneSpecified() throws IOException {
    PluginManager pluginManager = new PluginManager();
    Configuration conf = new Configuration(false);
    conf.set(TEST_KEY, TEST_VAL);
    UserPayload defaultPayload = TezUtils.createUserPayloadFromConf(conf);

    // No plugins. Non local
    PluginManager.PluginDescriptors pluginDescriptorsNonLocal = pluginManager.parseAllPlugins(false, defaultPayload);

    verifyDescAndMap(pluginDescriptorsNonLocal.getTaskSchedulerDescriptors(),
        pluginManager.getTaskSchedulers(), 1, true,
        TezConstants.getTezYarnServicePluginName());
    verifyDescAndMap(pluginDescriptorsNonLocal.getContainerLauncherDescriptors(),
        pluginManager.getContainerLaunchers(), 1, true,
        TezConstants.getTezYarnServicePluginName());
    verifyDescAndMap(pluginDescriptorsNonLocal.getTaskCommunicatorDescriptors(),
        pluginManager.getTaskCommunicators(), 1, true,
        TezConstants.getTezYarnServicePluginName());

    // No plugins. Local
    pluginManager = new PluginManager();

    PluginManager.PluginDescriptors pluginDescriptorsLocal = pluginManager.parseAllPlugins(true, defaultPayload);
    verifyDescAndMap(pluginDescriptorsLocal.getTaskSchedulerDescriptors(),
        pluginManager.getTaskSchedulers(), 1, true,
        TezConstants.getTezUberServicePluginName());
    verifyDescAndMap(pluginDescriptorsLocal.getContainerLauncherDescriptors(),
        pluginManager.getContainerLaunchers(), 1, true,
        TezConstants.getTezUberServicePluginName());
    verifyDescAndMap(pluginDescriptorsLocal.getTaskCommunicatorDescriptors(),
        pluginManager.getTaskCommunicators(), 1, true,
        TezConstants.getTezUberServicePluginName());
  }

  @Test
  @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS)
  public void testParseAllPluginsCustomAndYarnSpecified() throws IOException {
    Configuration conf = new Configuration(false);
    conf.set(TEST_KEY, TEST_VAL);
    UserPayload defaultPayload = TezUtils.createUserPayloadFromConf(conf);
    TezUserPayloadProto payloadProto = TezUserPayloadProto.newBuilder()
        .setUserPayload(ByteString.copyFrom(defaultPayload.getPayload())).build();

    AMPluginDescriptorProto proto = createAmPluginDescriptor(true, false, true, payloadProto);

    // Only plugin, Yarn.
    PluginManager pluginManager = new PluginManager(proto);
    PluginManager.PluginDescriptors pluginDescriptors = pluginManager.parseAllPlugins(false, defaultPayload);

    verifyDescAndMap(pluginDescriptors.getTaskSchedulerDescriptors(), pluginManager.getTaskSchedulers(),
        2, true, TezConstants.getTezYarnServicePluginName(), TS_NAME);
    verifyDescAndMap(pluginDescriptors.getContainerLauncherDescriptors(), pluginManager.getContainerLaunchers(),
        2, true, TezConstants.getTezYarnServicePluginName(), CL_NAME);
    verifyDescAndMap(pluginDescriptors.getTaskCommunicatorDescriptors(), pluginManager.getTaskCommunicators(),
        2, true, TezConstants.getTezYarnServicePluginName(), TC_NAME);

    assertNull(pluginDescriptors.getTaskSchedulerDescriptors().get(0).getClassName());
    assertNull(pluginDescriptors.getContainerLauncherDescriptors().get(0).getClassName());
    assertNull(pluginDescriptors.getTaskCommunicatorDescriptors().get(0).getClassName());

    assertEquals(TS_NAME + CLASS_SUFFIX, pluginDescriptors.getTaskSchedulerDescriptors().get(1).getClassName());
    assertEquals(CL_NAME + CLASS_SUFFIX, pluginDescriptors.getContainerLauncherDescriptors().get(1).getClassName());
    assertEquals(TC_NAME + CLASS_SUFFIX, pluginDescriptors.getTaskCommunicatorDescriptors().get(1).getClassName());
  }

  @Test
  @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS)
  public void testShutdownTezAMWithMissingRecoveryAndFailureOnMissingData() throws Exception {

    TezConfiguration conf = new TezConfiguration();
    conf.setBoolean(TezConfiguration.TEZ_AM_CREDENTIALS_MERGE, true);
    conf.setBoolean(TezConfiguration.TEZ_LOCAL_MODE, true);
    conf.set(TezConfiguration.TEZ_AM_STAGING_DIR, TEST_DIR.toString());
    conf.setBoolean(TezConfiguration.TEZ_AM_FAILURE_ON_MISSING_RECOVERY_DATA, true);
    conf.setBoolean(TezConfiguration.DAG_RECOVERY_ENABLED, true);

    /*
      Setting very high timeout because in case when TEZ_AM_FAILURE_ON_MISSING_RECOVERY_DATA is set, it should
      not time out, it should get shutdown earlier only without the timeout flow kicking in
     */
    conf.setInt(TezConfiguration.TEZ_SESSION_AM_DAG_SUBMIT_TIMEOUT_SECS, 1000000000);
    ApplicationId appId = ApplicationId.newInstance(1, 1);
    ApplicationAttemptId attemptId = ApplicationAttemptId.newInstance(appId, 2);

    FileSystem mockFs = mock(FileSystem.class);
    when(mockFs.exists(any())).thenReturn(false);

    DAGAppMasterForTest dam = new DAGAppMasterForTest(attemptId, true);

    dam.init(conf);
    Field field = DAGAppMasterForTest.class.getSuperclass().getDeclaredField("recoveryFS");
    field.setAccessible(true);
    field.set(dam, mockFs);

    dam.start();

    ArgumentCaptor<Path> captor = ArgumentCaptor.forClass(Path.class);
    // This ensures that recovery data file system was called for getting summary files, and it will return false
    verify(mockFs, times(2)).exists(captor.capture());

    assertTrue(captor.getAllValues().get(1).toString().contains("/recovery/1/summary"));
    assertTrue(captor.getAllValues().get(0).toString().contains("/recovery/1/RecoveryFatalErrorOccurred"));

    verify(dam.mockScheduler).setShouldUnregisterFlag();
    verify(dam.mockShutdown).shutdown();

    /*
     * Since the TEZ_AM_FAILURE_ON_MISSING_RECOVERY_DATA config is set,
     * DAG will be in ERRORed state if recovery was missing for attempts > 1
     */
    assertEquals(DAGAppMasterState.ERROR, dam.getState());
  }

  @Test
  public void testShutdownTezAMWithMissingRecoveryAndNoFailureOnMissingData() throws Exception {

    TezConfiguration conf = new TezConfiguration();
    conf.setBoolean(TezConfiguration.TEZ_AM_CREDENTIALS_MERGE, true);
    conf.setBoolean(TezConfiguration.TEZ_LOCAL_MODE, true);
    conf.set(TezConfiguration.TEZ_AM_STAGING_DIR, TEST_DIR.toString());
    conf.setBoolean(TezConfiguration.TEZ_AM_FAILURE_ON_MISSING_RECOVERY_DATA, false);
    conf.setBoolean(TezConfiguration.DAG_RECOVERY_ENABLED, true);
    conf.setInt(TezConfiguration.TEZ_SESSION_AM_DAG_SUBMIT_TIMEOUT_SECS, 1);
    ApplicationId appId = ApplicationId.newInstance(1, 1);
    ApplicationAttemptId attemptId = ApplicationAttemptId.newInstance(appId, 2);

    FileSystem mockFs = mock(FileSystem.class);
    when(mockFs.exists(any())).thenReturn(false);

    DAGAppMasterForTest dam = new DAGAppMasterForTest(attemptId, true);

    dam.init(conf);
    Field field = DAGAppMasterForTest.class.getSuperclass().getDeclaredField("recoveryFS");
    field.setAccessible(true);
    field.set(dam, mockFs);

    dam.start();
    // Waiting for session timeout interval to kick in, which is set to 1 s
    Thread.sleep(2000);

    ArgumentCaptor<Path> captor = ArgumentCaptor.forClass(Path.class);
    // This ensures that recovery data file system was called for getting summary files, and it will return false
    verify(mockFs, times(2)).exists(captor.capture());

    assertTrue(captor.getAllValues().get(1).toString().contains("/recovery/1/summary"));
    assertTrue(captor.getAllValues().get(0).toString().contains("/recovery/1/RecoveryFatalErrorOccurred"));

    verify(dam.mockScheduler).setShouldUnregisterFlag();
    verify(dam.mockShutdown).shutdown();

    /*
     * Since the TEZ_AM_FAILURE_ON_MISSING_RECOVERY_DATA config is unset,
     * DAG will be in SUCCEEDED state if recovery was missing and timeout got triggered for attempts > 1
     */
    assertEquals(DAGAppMasterState.SUCCEEDED, dam.getState());
  }

  private void verifyDescAndMap(List<NamedEntityDescriptor> descriptors, BiMap<String, Integer> map,
                                int numExpected, boolean verifyPayload,
                                String... expectedNames) throws
      IOException {
    Preconditions.checkArgument(expectedNames.length == numExpected);
    assertEquals(numExpected, descriptors.size());
    assertEquals(numExpected, map.size());
    for (int i = 0; i < numExpected; i++) {
      assertEquals(expectedNames[i], descriptors.get(i).getEntityName());
      if (verifyPayload) {
        assertEquals(TEST_VAL,
            TezUtils.createConfFromUserPayload(descriptors.get(0).getUserPayload()).get(TEST_KEY));
      }
      assertEquals((int) map.get(expectedNames[i]), i);
      assertSame(map.inverse().get(i), expectedNames[i]);
    }
  }

  private AMPluginDescriptorProto createAmPluginDescriptor(boolean enableYarn, boolean enableUber,
                                                           boolean addCustom,
                                                           TezUserPayloadProto payloadProto) {
    AMPluginDescriptorProto.Builder builder = AMPluginDescriptorProto.newBuilder()
        .setUberEnabled(enableUber)
        .setContainersEnabled(enableYarn);
    if (addCustom) {
      builder.addTaskSchedulers(
          TezNamedEntityDescriptorProto.newBuilder()
              .setName(TS_NAME)
              .setEntityDescriptor(
                  DAGProtos.TezEntityDescriptorProto.newBuilder()
                      .setClassName(TS_NAME + CLASS_SUFFIX)
                      .setTezUserPayload(payloadProto)))
          .addContainerLaunchers(
              TezNamedEntityDescriptorProto.newBuilder()
                  .setName(CL_NAME)
                  .setEntityDescriptor(
                      DAGProtos.TezEntityDescriptorProto.newBuilder()
                          .setClassName(CL_NAME + CLASS_SUFFIX)
                          .setTezUserPayload(payloadProto)))
          .addTaskCommunicators(
              TezNamedEntityDescriptorProto.newBuilder()
                  .setName(TC_NAME)
                  .setEntityDescriptor(
                      DAGProtos.TezEntityDescriptorProto.newBuilder()
                          .setClassName(TC_NAME + CLASS_SUFFIX)
                          .setTezUserPayload(payloadProto)));
    }
    return builder.build();
  }


  @Test
  public void testDagCredentialsWithoutMerge() throws Exception {
    testDagCredentials(false);
  }

  @Test
  public void testDagCredentialsWithMerge() throws Exception {
    testDagCredentials(true);
  }

  @Test
  public void testGetACLFailure() throws Exception {
    ApplicationId appId = ApplicationId.newInstance(1, 1);
    ApplicationAttemptId attemptId = ApplicationAttemptId.newInstance(appId, 2);
    DAGAppMasterForTest dam = new DAGAppMasterForTest(attemptId, true);
    TezConfiguration conf = new TezConfiguration(false);
    conf.setBoolean(TezConfiguration.DAG_RECOVERY_ENABLED, false);
    dam.init(conf);
    TezUncheckedException e1 = assertThrows(TezUncheckedException.class, () -> dam.getContext().getApplicationACLs());
    assertTrue(e1.getMessage()
        .contains("Cannot get ApplicationACLs before all services have started, The current service state is INITED"));
    dam.start();
    dam.stop();
    Mockito.when(dam.mockShutdown.getShutdownTime()).thenReturn(Date.from(Instant.ofEpochMilli(Time.now())));
    TezUncheckedException e2 = assertThrows(TezUncheckedException.class, () -> dam.getContext().getApplicationACLs());
    assertTrue(e2.getMessage()
        .contains("Cannot get ApplicationACLs before all services have started, The current service state is STOPPED"));
  }

  @Test
  @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS)
  public void testRejectedSubmissionLeavesStateUntouched() throws Exception {
    ApplicationId appId = ApplicationId.newInstance(1, 1);
    ApplicationAttemptId attemptId = ApplicationAttemptId.newInstance(appId, 1);
    DAGAppMasterForTest dam = new DAGAppMasterForTest(attemptId, true);
    TezConfiguration conf = new TezConfiguration(false);
    conf.setBoolean(TezConfiguration.DAG_RECOVERY_ENABLED, false);
    dam.init(conf);
    dam.start();
    try {
      Field currentDagField = DAGAppMaster.class.getDeclaredField("currentDAG");
      currentDagField.setAccessible(true);
      Field amResourcesField = DAGAppMaster.class.getDeclaredField("amResources");
      amResourcesField.setAccessible(true);
      @SuppressWarnings("unchecked")
      Map<String, LocalResource> amResources = (Map<String, LocalResource>) amResourcesField.get(dam);
      Map<String, LocalResource> amResourcesBefore = new HashMap<>(amResources);

      Map<String, LocalResource> additionalResources = new HashMap<>();
      additionalResources.put("ok.jar", mock(LocalResource.class));
      additionalResources.put("../evil.jar", mock(LocalResource.class));
      DAGPlan dagPlan = DAGPlan.newBuilder().setName("rejected").build();

      TezException e = assertThrows(TezException.class,
          () -> dam.submitDAGToAppMaster(dagPlan, additionalResources));
      assertTrue(e.getCause() instanceof IllegalArgumentException, "Unexpected cause: " + e.getCause());
      assertNull(currentDagField.get(dam), "currentDAG must not be set by a rejected submission");
      assertNull(dam.getContext().getCurrentDAG(), "context DAG must not be set by a rejected submission");
      assertEquals(amResourcesBefore, amResources, "amResources must not change on a rejected submission");
    } finally {
      dam.stop();
    }
  }

  @Test
  public void testBadProgress() throws Exception {
    TezConfiguration conf = new TezConfiguration();
    conf.setBoolean(TezConfiguration.TEZ_AM_CREDENTIALS_MERGE, true);
    conf.setBoolean(TezConfiguration.TEZ_LOCAL_MODE, true);
    conf.set(TezConfiguration.TEZ_AM_STAGING_DIR, TEST_DIR.toString());
    ApplicationId appId = ApplicationId.newInstance(1, 1);
    ApplicationAttemptId attemptId = ApplicationAttemptId.newInstance(appId, 1);

    // create some sample AM credentials
    Credentials amCreds = new Credentials();
    JobTokenSecretManager jtsm = new JobTokenSecretManager(conf);
    JobTokenIdentifier identifier = new JobTokenIdentifier(
        new Text(appId.toString()));
    Token<JobTokenIdentifier> sessionToken =
        new Token<JobTokenIdentifier>(identifier, jtsm);
    sessionToken.setService(identifier.getJobId());
    TokenCache.setSessionToken(sessionToken, amCreds);
    TestTokenSecretManager ttsm = new TestTokenSecretManager();
    Text tokenAlias1 = new Text("alias1");
    Token<TestTokenIdentifier> amToken1 = new Token<TestTokenIdentifier>(
        new TestTokenIdentifier(new Text("amtoken1")), ttsm);
    amCreds.addToken(tokenAlias1, amToken1);

    FileSystem fs = FileSystem.getLocal(conf);
    FSDataOutputStream sessionJarsPBOutStream =
        TezCommonUtils.createFileForAM(fs, new Path(TEST_DIR.toString(),
            TezConstants.TEZ_AM_LOCAL_RESOURCES_PB_FILE_NAME));
    DAGProtos.PlanLocalResourcesProto.getDefaultInstance()
        .writeDelimitedTo(sessionJarsPBOutStream);
    sessionJarsPBOutStream.close();
    DAGAppMaster am = spy(new DAGAppMaster(attemptId,
        ContainerId.newContainerId(attemptId, 1),
        new MonotonicClock(), 1, true,
        TEST_DIR.toString(), new String[] {TEST_DIR.toString()},
        new String[] {TEST_DIR.toString()},
        new TezApiVersionInfo().getVersion(), amCreds,
        "someuser", null, new LocalNodeContext("127.0.0.1", 0, 0)));
    when(am.getState()).thenReturn(DAGAppMasterState.RUNNING);
    am.init(conf);
    am.start();
    Credentials dagCreds = new Credentials();
    Token<TestTokenIdentifier> dagToken1 = new Token<TestTokenIdentifier>(
        new TestTokenIdentifier(new Text("dagtoken1")), ttsm);
    dagCreds.addToken(tokenAlias1, dagToken1);
    Text tokenAlias3 = new Text("alias3");
    Token<TestTokenIdentifier> dagToken2 = new Token<TestTokenIdentifier>(
        new TestTokenIdentifier(new Text("dagtoken2")), ttsm);
    dagCreds.addToken(tokenAlias3, dagToken2);
    TezDAGID dagId = TezDAGID.getInstance(appId, 1);
    DAGPlan dagPlan = DAGPlan.newBuilder()
        .setName("somedag")
        .setCredentialsBinary(
            DagTypeConverters.convertCredentialsToProto(dagCreds))
        .build();
    DAGImpl dag = spy(am.createDAG(dagPlan, dagId));
    am.setCurrentDAG(dag);
    when(dag.getState()).thenReturn(DAGState.RUNNING);
    Map<TezVertexID, Vertex> map = new HashMap<TezVertexID, Vertex>();
    TezVertexID mockVertexID = mock(TezVertexID.class);
    Vertex mockVertex = mock(Vertex.class);
    when(mockVertex.getProgress()).thenReturn(Float.NaN);
    map.put(mockVertexID, mockVertex);
    when(dag.getVertices()).thenReturn(map);
    when(dag.getTotalVertices()).thenReturn(1);
    assertEquals(0, am.getProgress(), 0, "Progress was NaN and should be reported as 0");
    when(mockVertex.getProgress()).thenReturn(-10f);
    assertEquals(0, am.getProgress(), 0, "Progress was negative and should be reported as 0");
    when(mockVertex.getProgress()).thenReturn(1.0000567f);
    assertEquals(1.0f, am.getProgress(), 0.0f,
        "Progress was greater than 1 by a small float precision " + "1.0000567 and should be reported as 1");
    when(mockVertex.getProgress()).thenReturn(10f);
    assertEquals(1.0f, am.getProgress(), 0.0f, "Progress was greater than 1 and should be reported as 1");
  }

  @SuppressWarnings("deprecation")
  private void testDagCredentials(boolean doMerge) throws IOException {
    TezConfiguration conf = new TezConfiguration();
    conf.setBoolean(TezConfiguration.TEZ_AM_CREDENTIALS_MERGE, doMerge);
    conf.setBoolean(TezConfiguration.TEZ_LOCAL_MODE, true);
    conf.set(TezConfiguration.TEZ_AM_STAGING_DIR, TEST_DIR.toString());
    ApplicationId appId = ApplicationId.newInstance(1, 1);
    ApplicationAttemptId attemptId = ApplicationAttemptId.newInstance(appId, 1);

    // create some sample AM credentials
    Credentials amCreds = new Credentials();
    JobTokenSecretManager jtsm = new JobTokenSecretManager(conf);
    JobTokenIdentifier identifier = new JobTokenIdentifier(
        new Text(appId.toString()));
    Token<JobTokenIdentifier> sessionToken =
        new Token<JobTokenIdentifier>(identifier, jtsm);
    sessionToken.setService(identifier.getJobId());
    TokenCache.setSessionToken(sessionToken, amCreds);
    TestTokenSecretManager ttsm = new TestTokenSecretManager();
    Text tokenAlias1 = new Text("alias1");
    Token<TestTokenIdentifier> amToken1 = new Token<TestTokenIdentifier>(
        new TestTokenIdentifier(new Text("amtoken1")), ttsm);
    amCreds.addToken(tokenAlias1, amToken1);
    Text tokenAlias2 = new Text("alias2");
    Token<TestTokenIdentifier> amToken2 = new Token<TestTokenIdentifier>(
        new TestTokenIdentifier(new Text("amtoken2")), ttsm);
    amCreds.addToken(tokenAlias2, amToken2);

    FileSystem fs = FileSystem.getLocal(conf);
    FSDataOutputStream sessionJarsPBOutStream =
        TezCommonUtils.createFileForAM(fs, new Path(TEST_DIR.toString(),
            TezConstants.TEZ_AM_LOCAL_RESOURCES_PB_FILE_NAME));
    DAGProtos.PlanLocalResourcesProto.getDefaultInstance()
        .writeDelimitedTo(sessionJarsPBOutStream);
    sessionJarsPBOutStream.close();
    DAGAppMaster am = new DAGAppMaster(attemptId,
        ContainerId.newInstance(attemptId, 1),
        new SystemClock(), 1, true,
        TEST_DIR.toString(), new String[] {TEST_DIR.toString()},
        new String[] {TEST_DIR.toString()},
        new TezApiVersionInfo().getVersion(), amCreds,
        "someuser", null, new LocalNodeContext("127.0.0.1", 0, 0));
    am.init(conf);
    am.start();

    // create some sample DAG credentials
    Credentials dagCreds = new Credentials();
    Token<TestTokenIdentifier> dagToken1 = new Token<TestTokenIdentifier>(
        new TestTokenIdentifier(new Text("dagtoken1")), ttsm);
    dagCreds.addToken(tokenAlias2, dagToken1);
    Text tokenAlias3 = new Text("alias3");
    Token<TestTokenIdentifier> dagToken2 = new Token<TestTokenIdentifier>(
        new TestTokenIdentifier(new Text("dagtoken2")), ttsm);
    dagCreds.addToken(tokenAlias3, dagToken2);

    TezDAGID dagId = TezDAGID.getInstance(appId, 1);
    DAGPlan dagPlan = DAGPlan.newBuilder()
        .setName("somedag")
        .setCredentialsBinary(
            DagTypeConverters.convertCredentialsToProto(dagCreds))
        .build();
    DAGImpl dag = am.createDAG(dagPlan, dagId);
    Credentials fetchedDagCreds = dag.getCredentials();
    am.stop();

    Token<? extends TokenIdentifier> fetchedToken1 =
        fetchedDagCreds.getToken(tokenAlias1);
    if (doMerge) {
      assertNotNull(fetchedToken1, "AM creds missing from DAG creds");
      compareTestTokens(amToken1, fetchedDagCreds.getToken(tokenAlias1));
    } else {
      assertNull(fetchedToken1, "AM creds leaked to DAG creds");
    }
    compareTestTokens(dagToken1, fetchedDagCreds.getToken(tokenAlias2));
    compareTestTokens(dagToken2, fetchedDagCreds.getToken(tokenAlias3));
  }

  private static void compareTestTokens(
      Token<? extends TokenIdentifier> expected,
      Token<? extends TokenIdentifier> actual) throws IOException {
    TestTokenIdentifier expectedId = getTestTokenIdentifier(expected);
    TestTokenIdentifier actualId = getTestTokenIdentifier(actual);
    assertEquals(expectedId.getTestId(), actualId.getTestId(), "Token id not preserved");
  }

  private static TestTokenIdentifier getTestTokenIdentifier(
      Token<? extends TokenIdentifier> token) throws IOException {
    ByteArrayInputStream buf = new ByteArrayInputStream(token.getIdentifier());
    DataInputStream in = new DataInputStream(buf);
    TestTokenIdentifier tokenId = new TestTokenIdentifier();
    tokenId.readFields(in);
    in.close();
    return tokenId;
  }

  private static class TestTokenIdentifier extends TokenIdentifier {
    private static Text KIND_NAME = new Text("test-token");

    private Text testId;

    public TestTokenIdentifier() {
      this(new Text());
    }

    public TestTokenIdentifier(Text id) {
      testId = id;
    }

    @Override
    public void readFields(DataInput in) throws IOException {
      testId.readFields(in);
    }

    @Override
    public void write(DataOutput out) throws IOException {
      testId.write(out);
    }

    @Override
    public Text getKind() {
      return KIND_NAME;
    }

    @Override
    public UserGroupInformation getUser() {
      return UserGroupInformation.createRemoteUser("token-user");
    }

    public Text getTestId() {
      return testId;
    }
  }

  private static class TestTokenSecretManager extends
      SecretManager<TestTokenIdentifier> {
    @Override
    public byte[] createPassword(TestTokenIdentifier id) {
      return id.getBytes();
    }

    @Override
    public byte[] retrievePassword(TestTokenIdentifier id)
        throws InvalidToken {
      return id.getBytes();
    }

    @Override
    public TestTokenIdentifier createIdentifier() {
      return new TestTokenIdentifier();
    }
  }

  public static class DAGAppMasterForTest extends DAGAppMaster {
    private DAGAppMasterShutdownHandler mockShutdown;
    private TaskSchedulerManager mockScheduler = mock(TaskSchedulerManager.class);
    private DAGAppMasterReadinessService mockAppMasterReadinessService = mock(DAGAppMasterReadinessService.class);

    public DAGAppMasterForTest(ApplicationAttemptId attemptId, boolean isSession) {
      super(attemptId, ContainerId.newContainerId(attemptId, 1), new SystemClock(),
          0, isSession, TEST_DIR.getAbsolutePath(),
          new String[] { TEST_DIR.getAbsolutePath() }, new String[] { TEST_DIR.getAbsolutePath() },
          new TezDagVersionInfo().getVersion(), createCredentials(), "jobname",
          null, new LocalNodeContext("hostname", 12345, 12346));
    }

    public static Credentials createCredentials() {
      Credentials creds = new Credentials();
      JobTokenSecretManager jtsm = new JobTokenSecretManager(new TezConfiguration());
      JobTokenIdentifier jtid = new JobTokenIdentifier(new Text());
      Token<JobTokenIdentifier> token = new Token<JobTokenIdentifier>(jtid, jtsm);
      TokenCache.setSessionToken(token, creds);
      return creds;
    }

    private static void stubSessionResources(Configuration conf) throws IOException {
      File file = new File(TEST_DIR, TezConstants.TEZ_AM_LOCAL_RESOURCES_PB_FILE_NAME);
      conf.set(TezConfiguration.TEZ_AM_STAGING_DIR, TEST_DIR.getAbsolutePath());
      FileOutputStream out = new FileOutputStream(file);
      PlanLocalResourcesProto planProto = PlanLocalResourcesProto.getDefaultInstance();
      planProto.writeDelimitedTo(out);
      out.close();
    }

    @Override
    public synchronized void serviceInit(Configuration conf) throws Exception {
      stubSessionResources(conf);
      conf.setBoolean(TezConfiguration.TEZ_AM_WEBSERVICE_ENABLE, false);
      super.serviceInit(conf);
    }

    @Override
    protected DAGAppMasterShutdownHandler createShutdownHandler() {
      mockShutdown = mock(DAGAppMasterShutdownHandler.class);
      return mockShutdown;
    }

    @Override
    protected TaskSchedulerManager createTaskSchedulerManager(
        List<NamedEntityDescriptor> taskSchedulerDescriptors) {
      return mockScheduler;
    }

    @Override
    protected DAGAppMasterReadinessService createAppMasterReadinessService() {
      return mockAppMasterReadinessService;
    }
  }
}
