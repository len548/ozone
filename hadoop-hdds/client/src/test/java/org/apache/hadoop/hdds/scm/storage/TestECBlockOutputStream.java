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

package org.apache.hadoop.hdds.scm.storage;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.client.ECReplicationConfig;
import org.apache.hadoop.hdds.client.ECReplicationConfig.EcCodec;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ChecksumType;
import org.apache.hadoop.hdds.scm.ContainerClientMetrics;
import org.apache.hadoop.hdds.scm.OzoneClientConfig;
import org.apache.hadoop.hdds.scm.StreamBufferArgs;
import org.apache.hadoop.hdds.scm.container.common.helpers.StorageContainerException;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Mock-based unit tests for {@link ECBlockOutputStream}.
 */
@Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class TestECBlockOutputStream {

  private static final int EC_CHUNK_SIZE = 4;
  private static final ECReplicationConfig REPLICATION_CONFIG =
      new ECReplicationConfig(3, 2, EcCodec.RS, EC_CHUNK_SIZE);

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
    config.setChecksumType(ChecksumType.CRC32);
    config.setBytesPerChecksum(EC_CHUNK_SIZE);
    return config;
  }

  private static ECBlockOutputStream createStream(MockECPipeline pipeline, int replicaIndex) throws IOException {
    OzoneClientConfig config = createConfig();
    StreamBufferArgs streamBufferArgs =
        StreamBufferArgs.getDefaultStreamBufferArgs(REPLICATION_CONFIG, config);
    return new ECBlockOutputStream(
        pipeline.getBlockID(),
        pipeline.getClientFactory(),
        pipeline.singleNodePipeline(replicaIndex),
        BufferPool.empty(),
        config,
        null,
        ContainerClientMetrics.acquire(),
        streamBufferArgs,
        () -> executor);
  }

  @Test
  void writeChunkAndPutBlock() throws Exception {
    MockECPipeline pipeline = new MockECPipeline(REPLICATION_CONFIG);
    byte[] data = new byte[] {1, 2, 3, 4};

    try (ECBlockOutputStream stream = createStream(pipeline, 1)) {
      stream.write(data, 0, data.length);
      stream.executePutBlock(true, true, data.length).get();
    }

    assertEquals(1, pipeline.getReceivedWriteChunks(1).size());
    assertEquals(1, pipeline.getReceivedPutBlocks(1).size());
    assertArrayEquals(data, pipeline.getAllReceivedData(1));
    assertEquals(data.length, pipeline.getReceivedBlockData(1).get(0).getChunks(0).getLen());
  }

  @Test
  void putBlockAddsStripeChecksumOnlyToFirstDataAndParityReplicas() throws Exception {
    ByteString stripeChecksum = ByteString.copyFromUtf8("stripe-checksum");

    assertStripeChecksumPresent(1, stripeChecksum);
    assertStripeChecksumAbsent(2, stripeChecksum);
    assertStripeChecksumPresent(4, stripeChecksum);
    assertStripeChecksumPresent(5, stripeChecksum);
  }

  @Test
  void writeFailureIsReportedThroughCurrentChunkFuture() throws Exception {
    MockECPipeline pipeline = new MockECPipeline(REPLICATION_CONFIG);
    pipeline.failWriteChunkAfter(3, 0,
        () -> new StorageContainerException("write failed", ContainerProtos.Result.IO_EXCEPTION));

    try (ECBlockOutputStream stream = createStream(pipeline, 3)) {
      stream.write(new byte[] {1, 2, 3, 4}, 0, EC_CHUNK_SIZE);

      ExecutionException e = assertThrows(ExecutionException.class, () -> stream.getCurrentChunkResponseFuture().get());
      assertInstanceOf(StorageContainerException.class, ExceptionUtils.getRootCause(e));
      assertInstanceOf(StorageContainerException.class, ExceptionUtils.getRootCause(stream.getIoException()));
    }
  }

  private static void assertStripeChecksumPresent(int replicaIndex, ByteString stripeChecksum) throws Exception {
    assertEquals(stripeChecksum, putBlockChunk(replicaIndex, stripeChecksum).getStripeChecksum());
  }

  private static void assertStripeChecksumAbsent(int replicaIndex, ByteString stripeChecksum) throws Exception {
    assertFalse(putBlockChunk(replicaIndex, stripeChecksum).hasStripeChecksum());
  }

  private static ContainerProtos.ChunkInfo putBlockChunk(int replicaIndex, ByteString stripeChecksum)
      throws Exception {
    MockECPipeline pipeline = new MockECPipeline(REPLICATION_CONFIG, new BlockID(1, replicaIndex));
    byte[] data = new byte[] {1, 2, 3, 4};

    try (ECBlockOutputStream stream = createStream(pipeline, replicaIndex)) {
      stream.write(data, 0, data.length);
      stream.executePutBlock(true, true, data.length, stripeChecksum).get();
    }

    assertTrue(pipeline.getReceivedPutBlocks(replicaIndex).size() > 0);
    return pipeline.getReceivedPutBlocks(replicaIndex).get(0)
        .getPutBlock().getBlockData().getChunks(0);
  }
}
