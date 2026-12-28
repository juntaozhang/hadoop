/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hdfs.server.datanode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Matchers.any;
import static org.mockito.Matchers.anyString;
import static org.mockito.Mockito.timeout;

import java.net.SocketTimeoutException;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.client.BlockReportOptions;
import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.protocolPB.DatanodeProtocolClientSideTranslatorPB;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FsDatasetSpi;
import org.apache.hadoop.hdfs.server.datanode.metrics.DataNodeMetrics;
import org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol;
import org.apache.hadoop.hdfs.server.protocol.DatanodeRegistration;
import org.apache.hadoop.hdfs.server.protocol.DatanodeStorage;
import org.apache.hadoop.hdfs.server.protocol.ReceivedDeletedBlockInfo;
import org.apache.hadoop.hdfs.server.protocol.StorageReceivedDeletedBlocks;
import org.apache.hadoop.hdfs.server.protocol.ReceivedDeletedBlockInfo.BlockStatus;
import org.apache.hadoop.metrics2.MetricsRecordBuilder;
import org.apache.hadoop.metrics2.MetricsSystem;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.test.MetricsAsserts;
import org.junit.Test;
import org.mockito.Mockito;

/**
 * Test counters for number of blocks in pending IBR.
 */
public class TestBlockCountersInPendingIBR {

  @Test
  public void testBlockCounters() throws Exception {
    final Configuration conf = new HdfsConfiguration();

    /*
     * Set a really long value for dfs.blockreport.intervalMsec and
     * dfs.heartbeat.interval, so that incremental block reports and heartbeats
     * won't be sent during this test unless they're triggered manually.
     */
    conf.setLong(DFSConfigKeys.DFS_BLOCKREPORT_INTERVAL_MSEC_KEY, 10800000L);
    conf.setLong(DFSConfigKeys.DFS_HEARTBEAT_INTERVAL_KEY, 1080L);

    final MiniDFSCluster cluster =
        new MiniDFSCluster.Builder(conf).numDataNodes(1).build();
    cluster.waitActive();
    final DatanodeProtocolClientSideTranslatorPB spy =
        InternalDataNodeTestUtils.spyOnBposToNN(
            cluster.getDataNodes().get(0), cluster.getNameNode());
    final DataNode datanode = cluster.getDataNodes().get(0);

    /* We should get 0 incremental block report. */
    Mockito.verify(spy, timeout(60000).times(0)).blockReceivedAndDeleted(
        any(DatanodeRegistration.class),
        anyString(),
        any(StorageReceivedDeletedBlocks[].class));

    /*
     * Create fake blocks notification on the DataNode. This will be sent with
     * the next incremental block report.
     */
    final BPServiceActor actor =
        datanode.getAllBpOs().get(0).getBPServiceActors().get(0);
    final FsDatasetSpi<?> dataset = datanode.getFSDataset();
    final DatanodeStorage storage;
    try (FsDatasetSpi.FsVolumeReferences volumes =
        dataset.getFsVolumeReferences()) {
      storage = dataset.getStorage(volumes.get(0).getStorageID());
    }

    ReceivedDeletedBlockInfo rdbi = null;
    /* block at status of RECEIVING_BLOCK */
    rdbi = new ReceivedDeletedBlockInfo(
        new Block(5678, 512, 1000),  BlockStatus.RECEIVING_BLOCK, null);
    actor.getIbrManager().addRDBI(rdbi, storage);

    /* block at status of RECEIVED_BLOCK */
    rdbi = new ReceivedDeletedBlockInfo(
        new Block(5679, 512, 1000),  BlockStatus.RECEIVED_BLOCK, null);
    actor.getIbrManager().addRDBI(rdbi, storage);

    /* block at status of DELETED_BLOCK */
    rdbi = new ReceivedDeletedBlockInfo(
        new Block(5680, 512, 1000),  BlockStatus.DELETED_BLOCK, null);
    actor.getIbrManager().addRDBI(rdbi, storage);

    /* verify counters before sending IBR */
    verifyBlockCounters(datanode, 3, 1, 1, 1);

    /* Manually trigger a block report. */
    datanode.triggerBlockReport(
        new BlockReportOptions.Factory().
            setIncremental(true).
            build()
    );

    /*
     * triggerBlockReport returns before the block report is actually sent. Wait
     * for it to be sent here.
     */
    Mockito.verify(spy, timeout(60000).times(1)).
        blockReceivedAndDeleted(
            any(DatanodeRegistration.class),
            anyString(),
            any(StorageReceivedDeletedBlocks[].class));

    /* verify counters after sending IBR */
    verifyBlockCounters(datanode, 0, 0, 0, 0);

    cluster.shutdown();
  }


  private void verifyBlockCounters(final DataNode datanode,
      final long blocksInPendingIBR, final long blocksReceivingInPendingIBR,
      final long blocksReceivedInPendingIBR,
      final long blocksDeletedInPendingIBR) {

    final MetricsRecordBuilder m = MetricsAsserts
        .getMetrics(datanode.getMetrics().name());

    MetricsAsserts.assertGauge("BlocksInPendingIBR",
        blocksInPendingIBR, m);
    MetricsAsserts.assertGauge("BlocksReceivingInPendingIBR",
        blocksReceivingInPendingIBR, m);
    MetricsAsserts.assertGauge("BlocksReceivedInPendingIBR",
        blocksReceivedInPendingIBR, m);
    MetricsAsserts.assertGauge("BlocksDeletedInPendingIBR",
        blocksDeletedInPendingIBR, m);
  }

  private DataNodeMetrics registeredMetrics(MetricsSystem ms, String name) {
    return ms.register(name, null, new DataNodeMetrics(name, "s", new int[0], null));
  }

  @Test(timeout = 60000)
  public void testIbrSendAttemptSuccessAndClear() throws Exception {
    MetricsSystem ms = DefaultMetricsSystem.instance();
    String regName = "TestIbrTotal-" + System.nanoTime();
    DataNodeMetrics metrics = registeredMetrics(ms, regName);
    try {
      IncrementalBlockReportManager mgr =
          new IncrementalBlockReportManager(60000L, metrics);
      DatanodeStorage st1 = Mockito.mock(DatanodeStorage.class);
      DatanodeStorage st2 = Mockito.mock(DatanodeStorage.class);
      mgr.addRDBI(new ReceivedDeletedBlockInfo(
          new Block(101L, 512L, 1000L), BlockStatus.RECEIVED_BLOCK, null), st1);
      mgr.addRDBI(new ReceivedDeletedBlockInfo(
          new Block(102L, 512L, 1000L), BlockStatus.RECEIVED_BLOCK, null), st2);

      mgr.sendIBRs(Mockito.mock(DatanodeProtocol.class),
          Mockito.mock(DatanodeRegistration.class), "bp1");
      MetricsRecordBuilder rb = MetricsAsserts.getMetrics(ms.getSource(regName));
      MetricsAsserts.assertCounter("IbrSendAttemptCount", 1L, rb);
      MetricsAsserts.assertCounter("IbrSendFailureCount", 0L, rb);
      MetricsAsserts.assertCounter("IncrementalBlockReportsNumOps", 1L, rb);

      mgr.addRDBI(new ReceivedDeletedBlockInfo(
          new Block(201L, 512L, 1000L), BlockStatus.RECEIVING_BLOCK, null), st1);
      mgr.clearIBRs();
      assertEquals(0, mgr.getPendingIBRSize());
    } finally {
      ms.unregisterSource(regName);
    }
  }

  @Test(timeout = 60000)
  public void testIbrFailureAttemptMetrics() throws Exception {
    MetricsSystem ms = DefaultMetricsSystem.instance();
    String regName = "TestIbrFail-" + System.nanoTime();
    DataNodeMetrics metrics = registeredMetrics(ms, regName);
    try {
      IncrementalBlockReportManager mgr =
          new IncrementalBlockReportManager(60000L, metrics);
      DatanodeStorage st = Mockito.mock(DatanodeStorage.class);
      mgr.addRDBI(new ReceivedDeletedBlockInfo(
          new Block(401L, 512L, 1000L), BlockStatus.RECEIVED_BLOCK, null), st);
      mgr.addRDBI(new ReceivedDeletedBlockInfo(
          new Block(402L, 512L, 1000L), BlockStatus.RECEIVED_BLOCK, null), st);

      DatanodeProtocol nn = Mockito.mock(DatanodeProtocol.class);
      DatanodeRegistration reg = Mockito.mock(DatanodeRegistration.class);
      Mockito.doThrow(new SocketTimeoutException("injected timeout")).doNothing()
          .when(nn).blockReceivedAndDeleted(
              any(DatanodeRegistration.class), anyString(),
              any(StorageReceivedDeletedBlocks[].class));

      try {
        mgr.sendIBRs(nn, reg, "bp1");
        fail("RPC IOException must propagate unchanged");
      } catch (SocketTimeoutException expected) {
        assertEquals("injected timeout", expected.getMessage());
      }

      MetricsRecordBuilder rb = MetricsAsserts.getMetrics(ms.getSource(regName));
      MetricsAsserts.assertCounter("IbrSendFailureCount", 1L, rb);
      MetricsAsserts.assertCounter("IbrSendAttemptCount", 1L, rb);
      MetricsAsserts.assertCounter("IncrementalBlockReportsNumOps", 0L, rb);
      assertEquals(1, mgr.getPendingIBRSize());

      Mockito.doNothing().when(nn).blockReceivedAndDeleted(
          any(DatanodeRegistration.class), anyString(),
          any(StorageReceivedDeletedBlocks[].class));
      mgr.sendIBRs(nn, reg, "bp1");

      rb = MetricsAsserts.getMetrics(ms.getSource(regName));
      MetricsAsserts.assertCounter("IbrSendFailureCount", 1L, rb);
      MetricsAsserts.assertCounter("IbrSendAttemptCount", 2L, rb);
      MetricsAsserts.assertCounter("IncrementalBlockReportsNumOps", 1L, rb);
    } finally {
      ms.unregisterSource(regName);
    }
  }

  @Test(timeout = 60000)
  public void testDualActorInterleavedIbrMetrics() throws Exception {
    MetricsSystem ms = DefaultMetricsSystem.instance();
    String regName = "TestDualActorIBR-" + System.nanoTime();
    final DataNodeMetrics metrics = registeredMetrics(ms, regName);
    try {
      final IncrementalBlockReportManager activeMgr =
          new IncrementalBlockReportManager(60000L, metrics);
      final IncrementalBlockReportManager standbyMgr =
          new IncrementalBlockReportManager(60000L, metrics);
      final DatanodeStorage st = Mockito.mock(DatanodeStorage.class);
      final DatanodeProtocol activeNN = Mockito.mock(DatanodeProtocol.class);
      final DatanodeProtocol standbyNN = Mockito.mock(DatanodeProtocol.class);
      final DatanodeRegistration reg = Mockito.mock(DatanodeRegistration.class);
      final CyclicBarrier roundDone = new CyclicBarrier(3);
      final CyclicBarrier roundAck = new CyclicBarrier(3);
      final AtomicReference<Throwable> failure = new AtomicReference<>();

      Thread active = new Thread(new Runnable() {
        @Override
        public void run() {
          try {
            for (int round = 0; round < 20; round++) {
              for (int k = 0; k < 4; k++) {
                activeMgr.addRDBI(new ReceivedDeletedBlockInfo(
                    new Block(100000L + round * 100L + k, 512L, 1000L),
                    BlockStatus.RECEIVED_BLOCK, null), st);
              }
              activeMgr.sendIBRs(activeNN, reg, "bp1");
              roundDone.await(10, TimeUnit.SECONDS);
              roundAck.await(10, TimeUnit.SECONDS);
            }
          } catch (Throwable t) {
            failure.compareAndSet(null, t);
          }
        }
      }, "active-ibr-test-thread");
      Thread standby = new Thread(new Runnable() {
        @Override
        public void run() {
          try {
            for (int round = 0; round < 20; round++) {
              for (int k = 0; k < 4; k++) {
                standbyMgr.addRDBI(new ReceivedDeletedBlockInfo(
                    new Block(500000L + round * 100L + k, 512L, 1000L),
                    BlockStatus.RECEIVED_BLOCK, null), st);
              }
              standbyMgr.sendIBRs(standbyNN, reg, "bp1");
              roundDone.await(10, TimeUnit.SECONDS);
              roundAck.await(10, TimeUnit.SECONDS);
            }
          } catch (Throwable t) {
            failure.compareAndSet(null, t);
          }
        }
      }, "standby-ibr-test-thread");

      active.start();
      standby.start();
      for (int round = 0; round < 20; round++) {
        roundDone.await(10, TimeUnit.SECONDS);
        MetricsRecordBuilder rb = MetricsAsserts.getMetrics(ms.getSource(regName));
        MetricsAsserts.assertCounter("IbrSendAttemptCount", 2L * (round + 1), rb);
        roundAck.await(10, TimeUnit.SECONDS);
      }
      active.join(10000);
      standby.join(10000);
      assertTrue(!active.isAlive() && !standby.isAlive());
      if (failure.get() != null) {
        throw new AssertionError("Worker failed", failure.get());
      }
      Mockito.verify(activeNN, Mockito.times(20)).blockReceivedAndDeleted(
          any(DatanodeRegistration.class), anyString(),
          any(StorageReceivedDeletedBlocks[].class));
      Mockito.verify(standbyNN, Mockito.times(20)).blockReceivedAndDeleted(
          any(DatanodeRegistration.class), anyString(),
          any(StorageReceivedDeletedBlocks[].class));
      MetricsRecordBuilder rb = MetricsAsserts.getMetrics(ms.getSource(regName));
      MetricsAsserts.assertCounter("IbrSendFailureCount", 0L, rb);
    } finally {
      ms.unregisterSource(regName);
    }
  }

}
