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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.client.ECReplicationConfig;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.BlockData;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.GetCommittedBlockLengthResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.PutBlockResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.Result;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.Type;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.WriteChunkResponseProto;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationType;
import org.apache.hadoop.hdds.scm.XceiverClientFactory;
import org.apache.hadoop.hdds.scm.XceiverClientReply;
import org.apache.hadoop.hdds.scm.XceiverClientSpi;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.scm.pipeline.PipelineID;

/**
 * Stateful test harness for EC writes. It models one EC pipeline as N
 * single-node {@link XceiverClientSpi} instances, one per EC replica index.
 */
public class MockECPipeline {

  private final ECReplicationConfig replicationConfig;
  private final BlockID blockID;
  private final Pipeline pipeline;
  private final XceiverClientFactory clientFactory;
  private final List<DatanodeDetails> nodes;
  private final Map<DatanodeDetails, Integer> replicaIndexes;
  private final Map<Integer, MockECXceiverClientSpi> clientsByReplicaIndex;

  public MockECPipeline(ECReplicationConfig replicationConfig) {
    this(replicationConfig, new BlockID(1, 1));
  }

  public MockECPipeline(ECReplicationConfig replicationConfig, BlockID blockID) {
    this.replicationConfig = replicationConfig;
    this.blockID = blockID;
    this.nodes = new ArrayList<>();
    this.replicaIndexes = new HashMap<>();
    this.clientsByReplicaIndex = new HashMap<>();

    for (int i = 1; i <= replicationConfig.getRequiredNodes(); i++) {
      DatanodeDetails node = MockDatanodeDetails.randomDatanodeDetails();
      nodes.add(node);
      replicaIndexes.put(node, i);
    }

    this.pipeline = Pipeline.newBuilder()
        .setId(PipelineID.randomId())
        .setReplicationConfig(replicationConfig)
        .setState(Pipeline.PipelineState.OPEN)
        .setNodes(nodes)
        .setReplicaIndexes(replicaIndexes)
        .build();

    for (int i = 1; i <= replicationConfig.getRequiredNodes(); i++) {
      clientsByReplicaIndex.put(i, new MockECXceiverClientSpi(singleNodePipeline(i), i));
    }
    this.clientFactory = new MockECXceiverClientFactory();
  }

  public Pipeline getPipeline() {
    return pipeline;
  }

  public Pipeline singleNodePipeline(int replicaIndex) {
    DatanodeDetails node = nodes.get(replicaIndex - 1);
    return Pipeline.newBuilder()
        .setId(pipeline.getId())
        .setReplicationConfig(replicationConfig)
        .setState(pipeline.getPipelineState())
        .setNodes(ImmutableList.of(node))
        .setReplicaIndexes(ImmutableMap.of(node, replicaIndex))
        .build();
  }

  public XceiverClientFactory getClientFactory() {
    return clientFactory;
  }

  public BlockID getBlockID() {
    return blockID;
  }

  public List<byte[]> getReceivedChunks(int replicaIndex) {
    return client(replicaIndex).receivedChunks;
  }

  public byte[] getAllReceivedData(int replicaIndex) {
    List<byte[]> chunks = getReceivedChunks(replicaIndex);
    int total = chunks.stream().mapToInt(c -> c.length).sum();
    byte[] result = new byte[total];
    int pos = 0;
    for (byte[] chunk : chunks) {
      System.arraycopy(chunk, 0, result, pos, chunk.length);
      pos += chunk.length;
    }
    return result;
  }

  public List<ContainerCommandRequestProto> getReceivedWriteChunks(int replicaIndex) {
    return client(replicaIndex).receivedWriteChunks;
  }

  public List<ContainerCommandRequestProto> getReceivedPutBlocks(int replicaIndex) {
    return client(replicaIndex).receivedPutBlocks;
  }

  public List<BlockData> getReceivedBlockData(int replicaIndex) {
    return client(replicaIndex).receivedBlockData;
  }

  public MockECPipeline failWriteChunkAfter(int replicaIndex, int n, Supplier<Throwable> err) {
    client(replicaIndex).failWriteChunkAfter(n, err);
    return this;
  }

  public MockECPipeline failPutBlockAfter(int replicaIndex, int n, Supplier<Throwable> err) {
    client(replicaIndex).failPutBlockAfter(n, err);
    return this;
  }

  private MockECXceiverClientSpi client(int replicaIndex) {
    MockECXceiverClientSpi client = clientsByReplicaIndex.get(replicaIndex);
    if (client == null) {
      throw new IllegalArgumentException("Unknown EC replica index: " + replicaIndex);
    }
    return client;
  }

  private XceiverClientSpi clientFor(Pipeline p) {
    int replicaIndex;
    try {
      DatanodeDetails firstNode = p.getFirstNode();
      replicaIndex = p.getReplicaIndex(firstNode);
    } catch (IOException e) {
      throw new IllegalArgumentException("Pipeline does not contain an EC replica index", e);
    }
    return client(replicaIndex);
  }

  private static GetCommittedBlockLengthResponseProto committedBlockLength(BlockData blockData) {
    long length = blockData.getChunksList().stream()
        .mapToLong(ContainerProtos.ChunkInfo::getLen)
        .sum();
    return GetCommittedBlockLengthResponseProto.newBuilder()
        .setBlockID(blockData.getBlockID())
        .setBlockLength(length)
        .build();
  }

  private static XceiverClientReply successfulReply(ContainerCommandResponseProto response, long logIndex) {
    XceiverClientReply reply = new XceiverClientReply(CompletableFuture.completedFuture(response));
    reply.setLogIndex(logIndex);
    return reply;
  }

  private static XceiverClientReply failedReply(Throwable t, long logIndex) {
    CompletableFuture<ContainerCommandResponseProto> failed = new CompletableFuture<>();
    failed.completeExceptionally(t);
    XceiverClientReply reply = new XceiverClientReply(failed);
    reply.setLogIndex(logIndex);
    return reply;
  }

  private final class MockECXceiverClientSpi extends XceiverClientSpi {
    private final Pipeline singleNodePipeline;
    private final int replicaIndex;
    private final AtomicLong nextLogIndex = new AtomicLong(1);
    private final List<byte[]> receivedChunks = Collections.synchronizedList(new ArrayList<>());
    private final List<ContainerCommandRequestProto> receivedWriteChunks =
        Collections.synchronizedList(new ArrayList<>());
    private final List<ContainerCommandRequestProto> receivedPutBlocks =
        Collections.synchronizedList(new ArrayList<>());
    private final List<BlockData> receivedBlockData = Collections.synchronizedList(new ArrayList<>());

    private volatile Supplier<Throwable> writeChunkFailure = null;
    private volatile int writeChunkFailAfter = Integer.MAX_VALUE;
    private final AtomicInteger writeChunkCount = new AtomicInteger(0);

    private volatile Supplier<Throwable> putBlockFailure = null;
    private volatile int putBlockFailAfter = Integer.MAX_VALUE;
    private final AtomicInteger putBlockCount = new AtomicInteger(0);

    private MockECXceiverClientSpi(Pipeline singleNodePipeline, int replicaIndex) {
      this.singleNodePipeline = singleNodePipeline;
      this.replicaIndex = replicaIndex;
    }

    private void failWriteChunkAfter(int n, Supplier<Throwable> err) {
      this.writeChunkFailAfter = n;
      this.writeChunkFailure = err;
    }

    private void failPutBlockAfter(int n, Supplier<Throwable> err) {
      this.putBlockFailAfter = n;
      this.putBlockFailure = err;
    }

    @Override
    public void connect() {
    }

    @Override
    public void close() {
    }

    @Override
    public Pipeline getPipeline() {
      return singleNodePipeline;
    }

    @Override
    public XceiverClientReply sendCommandAsync(ContainerCommandRequestProto request)
        throws IOException, ExecutionException, InterruptedException {
      long logIndex = nextLogIndex.getAndIncrement();
      switch (request.getCmdType()) {
      case WriteChunk:
        return handleWriteChunk(request, logIndex);
      case PutBlock:
        return handlePutBlock(request, logIndex);
      default:
        return successfulReply(ContainerCommandResponseProto.newBuilder()
            .setCmdType(request.getCmdType())
            .setResult(Result.SUCCESS)
            .build(), logIndex);
      }
    }

    private XceiverClientReply handleWriteChunk(ContainerCommandRequestProto request, long logIndex) {
      receivedWriteChunks.add(request);
      int count = writeChunkCount.incrementAndGet();
      if (count > writeChunkFailAfter && writeChunkFailure != null) {
        return failedReply(writeChunkFailure.get(), logIndex);
      }

      ContainerProtos.WriteChunkRequestProto writeChunk = request.getWriteChunk();
      receivedChunks.add(writeChunk.getData().toByteArray());
      if (writeChunk.hasBlock()) {
        receivedBlockData.add(writeChunk.getBlock().getBlockData());
      }

      return successfulReply(ContainerCommandResponseProto.newBuilder()
          .setCmdType(Type.WriteChunk)
          .setResult(Result.SUCCESS)
          .setWriteChunk(WriteChunkResponseProto.newBuilder())
          .build(), logIndex);
    }

    private XceiverClientReply handlePutBlock(ContainerCommandRequestProto request, long logIndex) {
      receivedPutBlocks.add(request);
      int count = putBlockCount.incrementAndGet();
      if (count > putBlockFailAfter && putBlockFailure != null) {
        return failedReply(putBlockFailure.get(), logIndex);
      }

      BlockData blockData = request.getPutBlock().getBlockData();
      receivedBlockData.add(blockData);
      return successfulReply(ContainerCommandResponseProto.newBuilder()
          .setCmdType(Type.PutBlock)
          .setResult(Result.SUCCESS)
          .setPutBlock(PutBlockResponseProto.newBuilder()
              .setCommittedBlockLength(committedBlockLength(blockData))
              .build())
          .build(), logIndex);
    }

    @Override
    public ReplicationType getPipelineType() {
      return ReplicationType.EC;
    }

    @Override
    public CompletableFuture<XceiverClientReply> watchForCommit(long index) {
      XceiverClientReply reply = new XceiverClientReply(null);
      reply.setLogIndex(index);
      return CompletableFuture.completedFuture(reply);
    }

    @Override
    public long getReplicatedMinCommitIndex() {
      return 0;
    }

    @Override
    public Map<DatanodeDetails, ContainerCommandResponseProto> sendCommandOnAllNodes(
        ContainerCommandRequestProto request) {
      return Collections.emptyMap();
    }

    @Override
    public String toString() {
      return "MockECXceiverClientSpi{" + "replicaIndex=" + replicaIndex + '}';
    }
  }

  private final class MockECXceiverClientFactory implements XceiverClientFactory {

    @Override
    public XceiverClientSpi acquireClient(Pipeline p) {
      return clientFor(p);
    }

    @Override
    public XceiverClientSpi acquireClient(Pipeline p, boolean topologyAware) {
      return clientFor(p);
    }

    @Override
    public XceiverClientSpi acquireClient(Pipeline p, boolean topologyAware, boolean allowShortCircuit) {
      return clientFor(p);
    }

    @Override
    public XceiverClientSpi acquireClientForReadData(Pipeline p, boolean allowShortCircuit) {
      return clientFor(p);
    }

    @Override
    public void releaseClient(XceiverClientSpi client, boolean invalidateClient) {
    }

    @Override
    public void releaseClient(XceiverClientSpi client, boolean invalidateClient, boolean topologyAware) {
    }

    @Override
    public void releaseClientForReadData(XceiverClientSpi client, boolean invalidateClient) {
    }

    @Override
    public void close() {
    }
  }
}
