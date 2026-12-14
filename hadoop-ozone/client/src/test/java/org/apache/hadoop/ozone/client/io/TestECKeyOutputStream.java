/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.ozone.client.io;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.client.ECReplicationConfig;
import org.apache.hadoop.hdds.client.ECReplicationConfig.EcCodec;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ChunkInfo;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandRequestProto;
import org.apache.hadoop.hdds.scm.ContainerClientMetrics;
import org.apache.hadoop.hdds.scm.OzoneClientConfig;
import org.apache.hadoop.hdds.scm.StreamBufferArgs;
import org.apache.hadoop.hdds.scm.XceiverClientFactory;
import org.apache.hadoop.hdds.scm.XceiverClientSpi;
import org.apache.hadoop.hdds.scm.container.common.helpers.ExcludeList;
import org.apache.hadoop.hdds.scm.container.common.helpers.StorageContainerException;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.scm.storage.MockECPipeline;
import org.apache.hadoop.io.ElasticByteBufferPool;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.om.helpers.OmKeyArgs;
import org.apache.hadoop.ozone.om.helpers.OmKeyCommitInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfoGroup;
import org.apache.hadoop.ozone.om.helpers.OpenKeySession;
import org.apache.hadoop.ozone.om.protocol.OzoneManagerProtocol;
import org.apache.hadoop.ozone.om.protocol.S3Auth;
import org.apache.ozone.erasurecode.rawcoder.RawErasureEncoder;
import org.apache.ozone.erasurecode.rawcoder.util.CodecUtil;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Mock-based unit tests for {@link ECKeyOutputStream}.
 */
@Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class TestECKeyOutputStream {

  private static final int EC_CHUNK_SIZE = 4;
  private static final int DATA_BLOCKS = 3;
  private static final int PARITY_BLOCKS = 2;
  private static final int INTERNAL_BLOCK_LEN = 2 * EC_CHUNK_SIZE;
  private static final int STRIPE_SIZE = DATA_BLOCKS * EC_CHUNK_SIZE;
  private static final int BLOCK_GROUP_SIZE = DATA_BLOCKS * INTERNAL_BLOCK_LEN;
  private static final ECReplicationConfig REPLICATION_CONFIG =
      new ECReplicationConfig(DATA_BLOCKS, PARITY_BLOCKS, EcCodec.RS, EC_CHUNK_SIZE);

  private static ExecutorService executor;

  @BeforeAll
  static void startExecutor() {
    executor = Executors.newCachedThreadPool();
  }

  @AfterAll
  static void stopExecutor() {
    executor.shutdownNow();
  }

  private static OzoneClientConfig createConfig() {
    OzoneClientConfig config = new OzoneClientConfig();
    config.setChecksumType(ContainerProtos.ChecksumType.CRC32);
    config.setBytesPerChecksum(EC_CHUNK_SIZE);
    return config;
  }

  private static ECKeyOutputStream createKeyStream(OzoneManagerProtocol omClient, MockECPipeline... pipelines)
      throws IOException {
    OzoneClientConfig config = createConfig();
    OmKeyInfo keyInfo = new OmKeyInfo.Builder()
        .setVolumeName("vol")
        .setBucketName("bucket")
        .setKeyName("testkey")
        .setDataSize(STRIPE_SIZE)
        .setReplicationConfig(REPLICATION_CONFIG)
        .build();
    OpenKeySession session = new OpenKeySession(1L, keyInfo, 0L);
    StreamBufferArgs streamBufferArgs =
        StreamBufferArgs.getDefaultStreamBufferArgs(REPLICATION_CONFIG, config);
    ThreadLocal<S3Auth> s3CredentialsProvider = new ThreadLocal<>();

    ECKeyOutputStream keyStream = (ECKeyOutputStream) new ECKeyOutputStream.Builder()
        .setReplicationConfig(REPLICATION_CONFIG)
        .setByteBufferPool(new ElasticByteBufferPool())
        .setS3CredentialsProvider(s3CredentialsProvider)
        .setHandler(session)
        .setXceiverClientManager(createSharedClientFactory(pipelines))
        .setOmClient(omClient)
        .setConfig(config)
        .setStreamBufferArgs(streamBufferArgs)
        .setClientMetrics(ContainerClientMetrics.acquire())
        .setExecutorServiceSupplier(() -> executor)
        .setOmVersion(OzoneManagerVersion.SOFTWARE_VERSION)
        .build();

    OmKeyLocationInfo firstBlock = locationInfo(pipelines[0]);
    OmKeyLocationInfoGroup version = new OmKeyLocationInfoGroup(0, Collections.singletonList(firstBlock));
    keyStream.addPreallocateBlocks(version, 0);
    return keyStream;
  }

  private static XceiverClientFactory createSharedClientFactory(MockECPipeline... pipelines) throws IOException {
    XceiverClientFactory factory = mock(XceiverClientFactory.class);
    doAnswer(invocation -> acquireFromMatchingPipeline(invocation.getArgument(0), pipelines))
        .when(factory).acquireClient(any(Pipeline.class));
    doAnswer(invocation -> acquireFromMatchingPipeline(invocation.getArgument(0), pipelines))
        .when(factory).acquireClient(any(Pipeline.class), anyBoolean());
    doAnswer(invocation -> acquireFromMatchingPipeline(invocation.getArgument(0), pipelines))
        .when(factory).acquireClient(any(Pipeline.class), anyBoolean(), anyBoolean());
    return factory;
  }

  private static XceiverClientSpi acquireFromMatchingPipeline(Pipeline p, MockECPipeline... pipelines)
      throws IOException {
    for (MockECPipeline pipeline : pipelines) {
      if (pipeline.getPipeline().getId().equals(p.getId())) {
        return pipeline.getClientFactory().acquireClient(p);
      }
    }
    throw new IOException("Unknown pipeline: " + p.getId());
  }

  private static OzoneManagerProtocol createOmClient(MockECPipeline... allocatedPipelines) throws IOException {
    return createOmClient(new ArrayList<>(), allocatedPipelines);
  }

  /**
   * Records a copy of each exclude list sent to OM, because the stream clears its exclude list on close.
   */
  private static OzoneManagerProtocol createOmClient(List<ExcludeList> sentExcludeLists,
      MockECPipeline... allocatedPipelines) throws IOException {
    OzoneManagerProtocol omClient = mock(OzoneManagerProtocol.class);
    AtomicInteger allocIndex = new AtomicInteger(0);
    doAnswer(invocation -> {
      ExcludeList excludeList = invocation.getArgument(2);
      ExcludeList copy = new ExcludeList();
      copy.addDatanodes(excludeList.getDatanodes());
      excludeList.getPipelineIds().forEach(copy::addPipeline);
      sentExcludeLists.add(copy);

      int idx = allocIndex.getAndIncrement();
      if (idx >= allocatedPipelines.length) {
        throw new IOException("No more EC block groups to allocate");
      }
      return locationInfo(allocatedPipelines[idx]);
    }).when(omClient).allocateBlock(any(OmKeyArgs.class), anyLong(), any(ExcludeList.class));
    when(omClient.commitKey(any(OmKeyArgs.class), anyLong())).thenReturn(new OmKeyCommitInfo(0, null));
    return omClient;
  }

  private static OmKeyLocationInfo locationInfo(MockECPipeline pipeline) {
    return new OmKeyLocationInfo.Builder()
        .setBlockID(pipeline.getBlockID())
        .setPipeline(pipeline.getPipeline())
        .setLength(INTERNAL_BLOCK_LEN)
        .build();
  }

  @Test
  void fullStripeWriteDistributesDataAndParity() throws Exception {
    MockECPipeline pipeline = new MockECPipeline(REPLICATION_CONFIG);
    byte[] data = sequentialBytes(STRIPE_SIZE);

    try (ECKeyOutputStream stream = createKeyStream(createOmClient(), pipeline)) {
      stream.write(data, 0, data.length);
    }

    assertArrayEquals(Arrays.copyOfRange(data, 0, 4), pipeline.getAllReceivedData(1));
    assertArrayEquals(Arrays.copyOfRange(data, 4, 8), pipeline.getAllReceivedData(2));
    assertArrayEquals(Arrays.copyOfRange(data, 8, 12), pipeline.getAllReceivedData(3));
    assertExpectedParity(data, pipeline);
  }

  @Test
  void multipleStripesInSameBlockGroup() throws Exception {
    MockECPipeline pipeline = new MockECPipeline(REPLICATION_CONFIG);
    byte[] data = sequentialBytes(BLOCK_GROUP_SIZE);

    try (ECKeyOutputStream stream = createKeyStream(createOmClient(), pipeline)) {
      stream.write(data, 0, data.length);
    }

    for (int i = 1; i <= DATA_BLOCKS; i++) {
      assertArrayEquals(dataCells(data, i), pipeline.getAllReceivedData(i));
    }
    assertExpectedParity(data, pipeline);

    for (int i = 1; i <= DATA_BLOCKS + PARITY_BLOCKS; i++) {
      List<ContainerCommandRequestProto> putBlocks = pipeline.getReceivedPutBlocks(i);
      assertEquals(2, putBlocks.size());
      assertFalse(putBlocks.get(0).getPutBlock().getEof());
      assertTrue(putBlocks.get(1).getPutBlock().getEof());
      assertEquals(2, putBlocks.get(1).getPutBlock().getBlockData().getChunksCount());
    }
    List<ChunkInfo> firstReplicaChunks = pipeline.getReceivedPutBlocks(1).get(1).getPutBlock().getBlockData()
        .getChunksList();
    assertTrue(firstReplicaChunks.stream().allMatch(ChunkInfo::hasStripeChecksum));
  }

  @Test
  void closeFlushesPartialStripeWithPaddingOnlyForParityGeneration() throws Exception {
    MockECPipeline pipeline = new MockECPipeline(REPLICATION_CONFIG);
    byte[] data = sequentialBytes(6);

    try (ECKeyOutputStream stream = createKeyStream(createOmClient(), pipeline)) {
      stream.write(data, 0, data.length);
    }

    assertArrayEquals(Arrays.copyOfRange(data, 0, 4), pipeline.getAllReceivedData(1));
    assertArrayEquals(Arrays.copyOfRange(data, 4, 6), pipeline.getAllReceivedData(2));
    assertEquals(0, pipeline.getAllReceivedData(3).length);
    assertEquals(EC_CHUNK_SIZE, pipeline.getAllReceivedData(4).length);
    assertEquals(EC_CHUNK_SIZE, pipeline.getAllReceivedData(5).length);
  }

  @Test
  void failedStripeWriteRetriesOnNewBlockGroup() throws Exception {
    MockECPipeline failedPipeline = new MockECPipeline(REPLICATION_CONFIG, new BlockID(1, 1));
    MockECPipeline retryPipeline = new MockECPipeline(REPLICATION_CONFIG, new BlockID(2, 2));
    failedPipeline.failWriteChunkAfter(2, 0,
        () -> new StorageContainerException("write failed", ContainerProtos.Result.IO_EXCEPTION));
    List<ExcludeList> sentExcludeLists = new ArrayList<>();
    OzoneManagerProtocol omClient = createOmClient(sentExcludeLists, retryPipeline);
    byte[] data = sequentialBytes(STRIPE_SIZE);

    try (ECKeyOutputStream stream = createKeyStream(omClient, failedPipeline, retryPipeline)) {
      stream.write(data, 0, data.length);
    }

    assertRetriedOnNewBlockGroup(sentExcludeLists, failedPipeline, 2, retryPipeline, data);
  }

  @Test
  void failedPutBlockRetriesOnNewBlockGroup() throws Exception {
    MockECPipeline failedPipeline = new MockECPipeline(REPLICATION_CONFIG, new BlockID(1, 1));
    MockECPipeline retryPipeline = new MockECPipeline(REPLICATION_CONFIG, new BlockID(2, 2));
    failedPipeline.failPutBlockAfter(4, 0,
        () -> new StorageContainerException("putBlock failed", ContainerProtos.Result.IO_EXCEPTION));
    List<ExcludeList> sentExcludeLists = new ArrayList<>();
    OzoneManagerProtocol omClient = createOmClient(sentExcludeLists, retryPipeline);
    byte[] data = sequentialBytes(STRIPE_SIZE);

    try (ECKeyOutputStream stream = createKeyStream(omClient, failedPipeline, retryPipeline)) {
      stream.write(data, 0, data.length);
    }

    assertRetriedOnNewBlockGroup(sentExcludeLists, failedPipeline, 4, retryPipeline, data);
  }

  @Test
  void writeCrossesBlockGroupBoundary() throws Exception {
    MockECPipeline pipeline1 = new MockECPipeline(REPLICATION_CONFIG, new BlockID(1, 1));
    MockECPipeline pipeline2 = new MockECPipeline(REPLICATION_CONFIG, new BlockID(2, 2));
    OzoneManagerProtocol omClient = createOmClient(pipeline2);
    byte[] data = sequentialBytes(BLOCK_GROUP_SIZE + EC_CHUNK_SIZE);

    try (ECKeyOutputStream stream = createKeyStream(omClient, pipeline1, pipeline2)) {
      stream.write(data, 0, data.length);
    }

    verify(omClient, times(1)).allocateBlock(any(OmKeyArgs.class), anyLong(), any(ExcludeList.class));
    assertEquals(BLOCK_GROUP_SIZE, totalDataReceived(pipeline1));
    assertEquals(EC_CHUNK_SIZE, totalDataReceived(pipeline2));
    assertArrayEquals(Arrays.copyOfRange(data, BLOCK_GROUP_SIZE, BLOCK_GROUP_SIZE + EC_CHUNK_SIZE),
        pipeline2.getAllReceivedData(1));
  }

  private static void assertRetriedOnNewBlockGroup(List<ExcludeList> sentExcludeLists, MockECPipeline failedPipeline,
      int failedReplicaIndex, MockECPipeline retryPipeline, byte[] data) throws IOException {
    assertEquals(1, sentExcludeLists.size());
    ExcludeList excludeList = sentExcludeLists.get(0);
    assertEquals(Collections.singleton(failedPipeline.getPipeline().getId()), excludeList.getPipelineIds());
    assertEquals(Collections.singleton(failedPipeline.singleNodePipeline(failedReplicaIndex).getFirstNode()),
        excludeList.getDatanodes());

    for (int i = 1; i <= DATA_BLOCKS; i++) {
      assertArrayEquals(dataCells(data, i), retryPipeline.getAllReceivedData(i));
    }
  }

  private static int totalDataReceived(MockECPipeline pipeline) {
    int total = 0;
    for (int i = 1; i <= DATA_BLOCKS; i++) {
      total += pipeline.getAllReceivedData(i).length;
    }
    return total;
  }

  private static void assertExpectedParity(byte[] data, MockECPipeline pipeline) throws IOException {
    int stripes = data.length / STRIPE_SIZE;
    byte[][] expectedParity = new byte[PARITY_BLOCKS][stripes * EC_CHUNK_SIZE];

    RawErasureEncoder encoder = CodecUtil.createRawEncoderWithFallback(REPLICATION_CONFIG);
    try {
      for (int s = 0; s < stripes; s++) {
        ByteBuffer[] dataBuffers = new ByteBuffer[DATA_BLOCKS];
        for (int i = 0; i < DATA_BLOCKS; i++) {
          int from = s * STRIPE_SIZE + i * EC_CHUNK_SIZE;
          dataBuffers[i] = ByteBuffer.wrap(Arrays.copyOfRange(data, from, from + EC_CHUNK_SIZE));
        }
        ByteBuffer[] parityBuffers = new ByteBuffer[PARITY_BLOCKS];
        for (int i = 0; i < PARITY_BLOCKS; i++) {
          parityBuffers[i] = ByteBuffer.allocate(EC_CHUNK_SIZE);
        }
        encoder.encode(dataBuffers, parityBuffers);
        for (int i = 0; i < PARITY_BLOCKS; i++) {
          System.arraycopy(parityBuffers[i].array(), 0, expectedParity[i], s * EC_CHUNK_SIZE, EC_CHUNK_SIZE);
        }
      }
    } finally {
      encoder.release();
    }

    for (int i = 0; i < PARITY_BLOCKS; i++) {
      assertArrayEquals(expectedParity[i], pipeline.getAllReceivedData(DATA_BLOCKS + i + 1));
    }
  }

  private static byte[] dataCells(byte[] data, int replicaIndex) {
    int stripes = data.length / STRIPE_SIZE;
    byte[] cells = new byte[stripes * EC_CHUNK_SIZE];
    for (int s = 0; s < stripes; s++) {
      System.arraycopy(data, s * STRIPE_SIZE + (replicaIndex - 1) * EC_CHUNK_SIZE, cells, s * EC_CHUNK_SIZE,
          EC_CHUNK_SIZE);
    }
    return cells;
  }

  private static byte[] sequentialBytes(int length) {
    byte[] data = new byte[length];
    for (int i = 0; i < length; i++) {
      data[i] = (byte) (i + 1);
    }
    return data;
  }
}
