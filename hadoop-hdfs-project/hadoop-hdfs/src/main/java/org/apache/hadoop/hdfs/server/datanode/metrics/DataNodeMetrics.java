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
package org.apache.hadoop.hdfs.server.datanode.metrics;

import static org.apache.hadoop.metrics2.impl.MsInfo.SessionId;

import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.metrics2.MetricsSystem;
import org.apache.hadoop.metrics2.annotation.Metric;
import org.apache.hadoop.metrics2.annotation.Metrics;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.metrics2.lib.MetricsRegistry;
import org.apache.hadoop.metrics2.lib.MutableCounterLong;
import org.apache.hadoop.metrics2.lib.MutableQuantiles;
import org.apache.hadoop.metrics2.lib.MutableRate;
import org.apache.hadoop.metrics2.lib.MutableGaugeInt;
import org.apache.hadoop.metrics2.lib.MutableGaugeLong;
import org.apache.hadoop.metrics2.source.JvmMetrics;

import java.util.concurrent.ThreadLocalRandom;

/**
 *
 * This class is for maintaining  the various DataNode statistics
 * and publishing them through the metrics interfaces.
 * This also registers the JMX MBean for RPC.
 * <p>
 * This class has a number of metrics variables that are publicly accessible;
 * these variables (objects) have methods to update their values;
 *  for example:
 *  <p> {@link #blocksRead}.inc()
 *
 */
@InterfaceAudience.Private
@Metrics(about="DataNode metrics", context="dfs")
public class DataNodeMetrics {

  @Metric MutableCounterLong bytesWritten;
  @Metric("Milliseconds spent writing")
  MutableCounterLong totalWriteTime;
  @Metric MutableCounterLong bytesRead;
  @Metric("Milliseconds spent reading")
  MutableCounterLong totalReadTime;
  @Metric MutableCounterLong blocksWritten;
  @Metric MutableCounterLong blocksRead;
  @Metric MutableCounterLong blocksReplicated;
  @Metric MutableCounterLong blocksRemoved;
  @Metric MutableCounterLong blocksVerified;
  @Metric MutableCounterLong blockVerificationFailures;
  @Metric MutableCounterLong blocksCached;
  @Metric MutableCounterLong blocksUncached;
  @Metric MutableCounterLong readsFromLocalClient;
  @Metric MutableCounterLong readsFromRemoteClient;
  @Metric MutableCounterLong writesFromLocalClient;
  @Metric MutableCounterLong writesFromRemoteClient;
  @Metric MutableCounterLong blocksGetLocalPathInfo;
  @Metric("Bytes read by remote client")
  MutableCounterLong remoteBytesRead;
  @Metric("Bytes written by remote client")
  MutableCounterLong remoteBytesWritten;

  // RamDisk metrics on read/write
  @Metric MutableCounterLong ramDiskBlocksWrite;
  @Metric MutableCounterLong ramDiskBlocksWriteFallback;
  @Metric MutableCounterLong ramDiskBytesWrite;
  @Metric MutableCounterLong ramDiskBlocksReadHits;

  // RamDisk metrics on eviction
  @Metric MutableCounterLong ramDiskBlocksEvicted;
  @Metric MutableCounterLong ramDiskBlocksEvictedWithoutRead;
  @Metric MutableRate        ramDiskBlocksEvictionWindowMs;
  final MutableQuantiles[]   ramDiskBlocksEvictionWindowMsQuantiles;


  // RamDisk metrics on lazy persist
  @Metric MutableCounterLong ramDiskBlocksLazyPersisted;
  @Metric MutableCounterLong ramDiskBlocksDeletedBeforeLazyPersisted;
  @Metric MutableCounterLong ramDiskBytesLazyPersisted;
  @Metric MutableRate        ramDiskBlocksLazyPersistWindowMs;
  final MutableQuantiles[]   ramDiskBlocksLazyPersistWindowMsQuantiles;

  @Metric MutableCounterLong fsyncCount;
  
  @Metric MutableCounterLong volumeFailures;

  @Metric("Count of network errors on the datanode")
  MutableCounterLong datanodeNetworkErrors;

  @Metric("Count of active dataNode xceivers")
  private MutableGaugeInt dataNodeActiveXceiversCount;

  @Metric MutableRate readBlockOp;
  @Metric MutableRate writeBlockOp;
  @Metric MutableRate blockChecksumOp;
  @Metric MutableRate copyBlockOp;
  @Metric MutableRate replaceBlockOp;
  @Metric MutableRate heartbeats;
  @Metric MutableRate heartbeatsTotal;
  @Metric MutableRate lifelines;
  @Metric MutableRate blockReports;
  @Metric MutableRate incrementalBlockReports;
  @Metric MutableRate cacheReports;
  @Metric private MutableRate finalizeBlockOp;
  @Metric private MutableRate checkAndUpdateOp;
  @Metric private MutableRate blockReportsCreateCostMills;
  @Metric MutableRate packetAckRoundTripTimeNanos;
  final MutableQuantiles[] packetAckRoundTripTimeNanosQuantiles;
  
  @Metric MutableRate flushNanos;
  final MutableQuantiles[] flushNanosQuantiles;
  
  @Metric MutableRate fsyncNanos;
  final MutableQuantiles[] fsyncNanosQuantiles;
  
  @Metric MutableRate sendDataPacketBlockedOnNetworkNanos;
  final MutableQuantiles[] sendDataPacketBlockedOnNetworkNanosQuantiles;
  @Metric MutableRate sendDataPacketTransferNanos;
  final MutableQuantiles[] sendDataPacketTransferNanosQuantiles;

  @Metric("Count of blocks in pending IBR")
  private MutableGaugeLong blocksInPendingIBR;
  @Metric("Count of blocks at receiving status in pending IBR")
  private MutableGaugeLong blocksReceivingInPendingIBR;
  @Metric("Count of blocks at received status in pending IBR")
  private MutableGaugeLong blocksReceivedInPendingIBR;
  @Metric("Count of blocks at deleted status in pending IBR")
  private MutableGaugeLong blocksDeletedInPendingIBR;
  @Metric("Count of erasure coding reconstruction tasks")
  MutableCounterLong ecReconstructionTasks;
  @Metric("Count of erasure coding failed reconstruction tasks")
  MutableCounterLong ecFailedReconstructionTasks;
  @Metric("Nanoseconds spent by decoding tasks")
  MutableCounterLong ecDecodingTimeNanos;
  @Metric("Bytes read by erasure coding worker")
  MutableCounterLong ecReconstructionBytesRead;
  @Metric("Bytes written by erasure coding worker")
  MutableCounterLong ecReconstructionBytesWritten;
  @Metric("Bytes remote read by erasure coding worker")
  MutableCounterLong ecReconstructionRemoteBytesRead;
  @Metric("Milliseconds spent on read by erasure coding worker")
  private MutableCounterLong ecReconstructionReadTimeMillis;
  @Metric("Milliseconds spent on decoding by erasure coding worker")
  private MutableCounterLong ecReconstructionDecodingTimeMillis;
  @Metric("Milliseconds spent on write by erasure coding worker")
  private MutableCounterLong ecReconstructionWriteTimeMillis;
  @Metric("Cumulative check and update dataset lock wait time sum in ms")
  private MutableCounterLong checkAndUpdateLockWaitMs;
  @Metric("Cumulative check and update lock acquisition count")
  private MutableCounterLong checkAndUpdateLockCount;
  @Metric("Cumulative finalize block dataset lock wait time sum in ms")
  private MutableCounterLong finalizeBlockLockWaitMs;
  @Metric("Cumulative finalize block lock hold time sum in ms")
  private MutableCounterLong finalizeBlockLockHoldMs;
  @Metric("Cumulative finalize block lock acquisition count")
  private MutableCounterLong finalizeBlockLockCount;
  @Metric("Cumulative check and update lock hold time sum in ms")
  private MutableCounterLong checkAndUpdateLockHoldMs;
  @Metric("Cumulative Active DNA_INVALIDATE handler time sum in ns")
  private MutableCounterLong commandInvalidateNanos;
  @Metric("Count of Active DNA_INVALIDATE timed handlers")
  private MutableCounterLong commandInvalidateCount;
  @Metric("Cumulative Active DNA_RECOVERBLOCK execution time sum in ns")
  private MutableCounterLong commandRecoverBlockNanos;
  @Metric("Count of Active DNA_RECOVERBLOCK executions")
  private MutableCounterLong commandRecoverBlockCount;
  @Metric("Cumulative other Active command execution time sum in ns")
  private MutableCounterLong commandOtherCommandNanos;
  @Metric("Count of other executed Active commands")
  private MutableCounterLong commandOtherCommandCount;
  @Metric("Cumulative DNA_REGISTER attempt time sum in ns")
  private MutableCounterLong commandRegisterNanos;
  @Metric("Count of DNA_REGISTER attempts")
  private MutableCounterLong commandRegisterCount;
  @Metric("Requested blocks of executed Active DNA_INVALIDATE commands")
  private MutableCounterLong dnaInvalidateHandledBlocks;
  @Metric("Current in-flight command action code (-1 when idle)")
  private MutableGaugeLong commandInFlightAction;
  @Metric("Current in-flight command start epoch ms (0 when idle)")
  private MutableGaugeLong commandInFlightSinceMs;
  @Metric("Cumulative finalize block fsyncDir outside-lock time sum in ms")
  private MutableCounterLong finalizeBlockFsyncDirMs;
  @Metric("Count of finalize block fsyncDir executions")
  private MutableCounterLong finalizeBlockFsyncDirCount;
  @Metric("Cumulative DirectoryScanner getDiskReport time sum in ms")
  private MutableCounterLong directoryScannerDiskReportMs;
  @Metric("Count of DirectoryScanner disk reports")
  private MutableCounterLong directoryScannerDiskReportCount;
  @Metric("Cumulative DirectoryScanner dataset lock wait time sum in ms")
  private MutableCounterLong directoryScannerLockWaitMs;
  @Metric("Cumulative DirectoryScanner sort time sum in ms")
  private MutableCounterLong directoryScannerSortMs;
  @Metric("Count of DirectoryScanner sorts")
  private MutableCounterLong directoryScannerSortCount;
  @Metric("Cumulative DirectoryScanner lock hold time sum in ms")
  private MutableCounterLong directoryScannerLockHoldMs;
  @Metric("Cumulative DirectoryScanner lock acquisition count")
  private MutableCounterLong directoryScannerLockCount;
  @Metric("Total diff entries found by DirectoryScanner")
  private MutableCounterLong directoryScannerDiffCount;
  @Metric("Cumulative IBR send attempt time sum in ms including failures")
  private MutableCounterLong ibrSendAttemptMs;
  @Metric("Count of IBR send attempts")
  private MutableCounterLong ibrSendAttemptCount;
  @Metric("IBR send failure count")
  private MutableCounterLong ibrSendFailureCount;
  @Metric("Count of failed createRbw rollback block cleanups")
  private MutableCounterLong createRbwRollbackCleanupFailureCount;
  @Metric("Cumulative create RBW dataset lock wait time sum in ms")
  private MutableCounterLong createRbwLockWaitMs;
  @Metric("Cumulative create RBW dataset lock hold time sum in ms")
  private MutableCounterLong createRbwLockHoldMs;
  @Metric("Cumulative create RBW lock acquisition count")
  private MutableCounterLong createRbwLockCount;
  @Metric("Cumulative create RBW rollback dataset lock wait time sum in ms")
  private MutableCounterLong createRbwRollbackLockWaitMs;
  @Metric("Cumulative create RBW rollback dataset lock hold time sum in ms")
  private MutableCounterLong createRbwRollbackLockHoldMs;
  @Metric("Cumulative create RBW rollback lock acquisition count")
  private MutableCounterLong createRbwRollbackLockCount;
  @Metric("Cumulative append dataset lock wait time sum in ms")
  private MutableCounterLong appendLockWaitMs;
  @Metric("Cumulative append dataset lock hold time sum in ms")
  private MutableCounterLong appendLockHoldMs;
  @Metric("Cumulative append lock acquisition count")
  private MutableCounterLong appendLockCount;
  @Metric("Cumulative update replica under recovery dataset lock wait time sum in ms")
  private MutableCounterLong updateReplicaLockWaitMs;
  @Metric("Cumulative update replica under recovery dataset lock hold time sum in ms")
  private MutableCounterLong updateReplicaLockHoldMs;
  @Metric("Cumulative update replica lock acquisition count")
  private MutableCounterLong updateReplicaLockCount;

  final MetricsRegistry registry = new MetricsRegistry("datanode");
  final String name;
  JvmMetrics jvmMetrics = null;
  
  public DataNodeMetrics(String name, String sessionId, int[] intervals,
      final JvmMetrics jvmMetrics) {
    this.name = name;
    this.jvmMetrics = jvmMetrics;    
    registry.tag(SessionId, sessionId);
    
    final int len = intervals.length;
    packetAckRoundTripTimeNanosQuantiles = new MutableQuantiles[len];
    flushNanosQuantiles = new MutableQuantiles[len];
    fsyncNanosQuantiles = new MutableQuantiles[len];
    sendDataPacketBlockedOnNetworkNanosQuantiles = new MutableQuantiles[len];
    sendDataPacketTransferNanosQuantiles = new MutableQuantiles[len];
    ramDiskBlocksEvictionWindowMsQuantiles = new MutableQuantiles[len];
    ramDiskBlocksLazyPersistWindowMsQuantiles = new MutableQuantiles[len];

    for (int i = 0; i < len; i++) {
      int interval = intervals[i];
      packetAckRoundTripTimeNanosQuantiles[i] = registry.newQuantiles(
          "packetAckRoundTripTimeNanos" + interval + "s",
          "Packet Ack RTT in ns", "ops", "latency", interval);
      flushNanosQuantiles[i] = registry.newQuantiles(
          "flushNanos" + interval + "s", 
          "Disk flush latency in ns", "ops", "latency", interval);
      fsyncNanosQuantiles[i] = registry.newQuantiles(
          "fsyncNanos" + interval + "s", "Disk fsync latency in ns", 
          "ops", "latency", interval);
      sendDataPacketBlockedOnNetworkNanosQuantiles[i] = registry.newQuantiles(
          "sendDataPacketBlockedOnNetworkNanos" + interval + "s", 
          "Time blocked on network while sending a packet in ns",
          "ops", "latency", interval);
      sendDataPacketTransferNanosQuantiles[i] = registry.newQuantiles(
          "sendDataPacketTransferNanos" + interval + "s", 
          "Time reading from disk and writing to network while sending " +
          "a packet in ns", "ops", "latency", interval);
      ramDiskBlocksEvictionWindowMsQuantiles[i] = registry.newQuantiles(
          "ramDiskBlocksEvictionWindows" + interval + "s",
          "Time between the RamDisk block write and eviction in ms",
          "ops", "latency", interval);
      ramDiskBlocksLazyPersistWindowMsQuantiles[i] = registry.newQuantiles(
          "ramDiskBlocksLazyPersistWindows" + interval + "s",
          "Time between the RamDisk block write and disk persist in ms",
          "ops", "latency", interval);
    }
  }

  public static DataNodeMetrics create(Configuration conf, String dnName) {
    String sessionId = conf.get(DFSConfigKeys.DFS_METRICS_SESSION_ID_KEY);
    MetricsSystem ms = DefaultMetricsSystem.instance();
    JvmMetrics jm = JvmMetrics.create("DataNode", sessionId, ms);
    String name = "DataNodeActivity-"+ (dnName.isEmpty()
        ? "UndefinedDataNodeName"+ ThreadLocalRandom.current().nextInt()
            : dnName.replace(':', '-'));

    // Percentile measurement is off by default, by watching no intervals
    int[] intervals = 
        conf.getInts(DFSConfigKeys.DFS_METRICS_PERCENTILES_INTERVALS_KEY);
    
    return ms.register(name, null, new DataNodeMetrics(name, sessionId,
        intervals, jm));
  }

  public String name() { return name; }

  public JvmMetrics getJvmMetrics() {
    return jvmMetrics;
  }
  
  public void addHeartbeat(long latency) {
    heartbeats.add(latency);
  }

  public void addHeartbeatTotal(long latency) {
    heartbeatsTotal.add(latency);
  }

  public void addLifeline(long latency) {
    lifelines.add(latency);
  }

  public void addBlockReport(long latency) {
    blockReports.add(latency);
  }

  public void addIncrementalBlockReport(long latency) {
    incrementalBlockReports.add(latency);
  }

  public void addFinalizeBlockOp(long latency) {
    finalizeBlockOp.add(latency);
  }

  public void addCheckAndUpdateOp(long latency) {
    checkAndUpdateOp.add(latency);
  }

  public void addBlockReportCreateCost(long latency) {
    blockReportsCreateCostMills.add(latency);
  }

  public void addCacheReport(long latency) {
    cacheReports.add(latency);
  }

  public void incrBlocksReplicated() {
    blocksReplicated.incr();
  }

  public void incrBlocksWritten() {
    blocksWritten.incr();
  }

  public void incrBlocksRemoved(int delta) {
    blocksRemoved.incr(delta);
  }

  public void incrBytesWritten(int delta) {
    bytesWritten.incr(delta);
  }

  public void incrBlockVerificationFailures() {
    blockVerificationFailures.incr();
  }

  public void incrBlocksVerified() {
    blocksVerified.incr();
  }


  public void incrBlocksCached(int delta) {
    blocksCached.incr(delta);
  }

  public void incrBlocksUncached(int delta) {
    blocksUncached.incr(delta);
  }

  public void addReadBlockOp(long latency) {
    readBlockOp.add(latency);
  }

  public void addWriteBlockOp(long latency) {
    writeBlockOp.add(latency);
  }

  public void addReplaceBlockOp(long latency) {
    replaceBlockOp.add(latency);
  }

  public void addCopyBlockOp(long latency) {
    copyBlockOp.add(latency);
  }

  public void addBlockChecksumOp(long latency) {
    blockChecksumOp.add(latency);
  }

  public void incrBytesRead(int delta) {
    bytesRead.incr(delta);
  }

  public void incrBlocksRead() {
    blocksRead.incr();
  }

  public void incrFsyncCount() {
    fsyncCount.incr();
  }

  public void incrTotalWriteTime(long timeTaken) {
    totalWriteTime.incr(timeTaken);
  }

  public void incrTotalReadTime(long timeTaken) {
    totalReadTime.incr(timeTaken);
  }


  public void addPacketAckRoundTripTimeNanos(long latencyNanos) {
    packetAckRoundTripTimeNanos.add(latencyNanos);
    for (MutableQuantiles q : packetAckRoundTripTimeNanosQuantiles) {
      q.add(latencyNanos);
    }
  }

  public void addFlushNanos(long latencyNanos) {
    flushNanos.add(latencyNanos);
    for (MutableQuantiles q : flushNanosQuantiles) {
      q.add(latencyNanos);
    }
  }

  public void addFsyncNanos(long latencyNanos) {
    fsyncNanos.add(latencyNanos);
    for (MutableQuantiles q : fsyncNanosQuantiles) {
      q.add(latencyNanos);
    }
  }

  public void shutdown() {
    DefaultMetricsSystem.shutdown();
  }

  public void incrWritesFromClient(boolean local, long size) {
    if(local) {
      writesFromLocalClient.incr();
    } else {
      writesFromRemoteClient.incr();
      remoteBytesWritten.incr(size);
    }
  }

  public void incrReadsFromClient(boolean local, long size) {

    if (local) {
      readsFromLocalClient.incr();
    } else {
      readsFromRemoteClient.incr();
      remoteBytesRead.incr(size);
    }
  }
  
  public void incrVolumeFailures() {
    volumeFailures.incr();
  }

  public void incrDatanodeNetworkErrors() {
    datanodeNetworkErrors.incr();
  }

  /** Increment for getBlockLocalPathInfo calls */
  public void incrBlocksGetLocalPathInfo() {
    blocksGetLocalPathInfo.incr();
  }

  public void addSendDataPacketBlockedOnNetworkNanos(long latencyNanos) {
    sendDataPacketBlockedOnNetworkNanos.add(latencyNanos);
    for (MutableQuantiles q : sendDataPacketBlockedOnNetworkNanosQuantiles) {
      q.add(latencyNanos);
    }
  }

  public void addSendDataPacketTransferNanos(long latencyNanos) {
    sendDataPacketTransferNanos.add(latencyNanos);
    for (MutableQuantiles q : sendDataPacketTransferNanosQuantiles) {
      q.add(latencyNanos);
    }
  }

  public void incrRamDiskBlocksWrite() {
    ramDiskBlocksWrite.incr();
  }

  public void incrRamDiskBlocksWriteFallback() {
    ramDiskBlocksWriteFallback.incr();
  }

  public void addRamDiskBytesWrite(long bytes) {
    ramDiskBytesWrite.incr(bytes);
  }

  public void incrRamDiskBlocksReadHits() {
    ramDiskBlocksReadHits.incr();
  }

  public void incrRamDiskBlocksEvicted() {
    ramDiskBlocksEvicted.incr();
  }

  public void incrRamDiskBlocksEvictedWithoutRead() {
    ramDiskBlocksEvictedWithoutRead.incr();
  }

  public void addRamDiskBlocksEvictionWindowMs(long latencyMs) {
    ramDiskBlocksEvictionWindowMs.add(latencyMs);
    for (MutableQuantiles q : ramDiskBlocksEvictionWindowMsQuantiles) {
      q.add(latencyMs);
    }
  }

  public void incrRamDiskBlocksLazyPersisted() {
    ramDiskBlocksLazyPersisted.incr();
  }

  public void incrRamDiskBlocksDeletedBeforeLazyPersisted() {
    ramDiskBlocksDeletedBeforeLazyPersisted.incr();
  }

  public void incrRamDiskBytesLazyPersisted(long bytes) {
    ramDiskBytesLazyPersisted.incr(bytes);
  }

  public void addRamDiskBlocksLazyPersistWindowMs(long latencyMs) {
    ramDiskBlocksLazyPersistWindowMs.add(latencyMs);
    for (MutableQuantiles q : ramDiskBlocksLazyPersistWindowMsQuantiles) {
      q.add(latencyMs);
    }
  }

  /**
   * Resets blocks in pending IBR to zero.
   */
  public void resetBlocksInPendingIBR() {
    blocksInPendingIBR.set(0);
    blocksReceivingInPendingIBR.set(0);
    blocksReceivedInPendingIBR.set(0);
    blocksDeletedInPendingIBR.set(0);
  }

  public void incrBlocksInPendingIBR() {
    blocksInPendingIBR.incr();
  }

  public void incrBlocksReceivingInPendingIBR() {
    blocksReceivingInPendingIBR.incr();
  }

  public void incrBlocksReceivedInPendingIBR() {
    blocksReceivedInPendingIBR.incr();
  }

  public void incrBlocksDeletedInPendingIBR() {
    blocksDeletedInPendingIBR.incr();
  }

  public void incrECReconstructionTasks() {
    ecReconstructionTasks.incr();
  }

  public void incrECFailedReconstructionTasks() {
    ecFailedReconstructionTasks.incr();
  }

  public void incrDataNodeActiveXceiversCount() {
    dataNodeActiveXceiversCount.incr();
  }

  public void decrDataNodeActiveXceiversCount() {
    dataNodeActiveXceiversCount.decr();
  }

  public void setDataNodeActiveXceiversCount(int value) {
    dataNodeActiveXceiversCount.set(value);
  }

  public void incrECDecodingTime(long decodingTimeNanos) {
    ecDecodingTimeNanos.incr(decodingTimeNanos);
  }

  public void incrECReconstructionBytesRead(long bytes) {
    ecReconstructionBytesRead.incr(bytes);
  }

  public void incrECReconstructionRemoteBytesRead(long bytes) {
    ecReconstructionRemoteBytesRead.incr(bytes);
  }

  public void incrECReconstructionBytesWritten(long bytes) {
    ecReconstructionBytesWritten.incr(bytes);
  }

  public void incrECReconstructionReadTime(long millis) {
    ecReconstructionReadTimeMillis.incr(millis);
  }

  public void incrECReconstructionWriteTime(long millis) {
    ecReconstructionWriteTimeMillis.incr(millis);
  }

  public void incrECReconstructionDecodingTime(long millis) {
    ecReconstructionDecodingTimeMillis.incr(millis);
  }


  public void addCheckAndUpdateLockWaitMs(long latency) {
    checkAndUpdateLockWaitMs.incr(latency);
    checkAndUpdateLockCount.incr();
  }

  public void addFinalizeBlockLockWaitMs(long latency) {
    finalizeBlockLockWaitMs.incr(latency);
    finalizeBlockLockCount.incr();
  }

  public void addFinalizeBlockLockHoldMs(long latency) {
    finalizeBlockLockHoldMs.incr(latency);
  }

  public void addCheckAndUpdateLockHoldMs(long latency) {
    checkAndUpdateLockHoldMs.incr(latency);
  }

  public void addCommandInvalidateNanos(long latency) {
    commandInvalidateNanos.incr(latency);
    commandInvalidateCount.incr();
  }

  public void addCommandRecoverBlockNanos(long latency) {
    commandRecoverBlockNanos.incr(latency);
    commandRecoverBlockCount.incr();
  }

  public void addCommandOtherCommandNanos(long latency) {
    commandOtherCommandNanos.incr(latency);
    commandOtherCommandCount.incr();
  }

  public void addCommandRegisterNanos(long latency) {
    commandRegisterNanos.incr(latency);
    commandRegisterCount.incr();
  }

  public void incrDnaInvalidateHandledBlocks(long delta) {
    dnaInvalidateHandledBlocks.incr(delta);
  }

  public void setCommandInFlight(long action, long sinceEpochMs) {
    commandInFlightAction.set(action);
    commandInFlightSinceMs.set(sinceEpochMs);
  }

  public void clearCommandInFlight() {
    setCommandInFlight(-1L, 0L);
  }

  public void addFinalizeBlockFsyncDirMs(long latency) {
    finalizeBlockFsyncDirMs.incr(latency);
    finalizeBlockFsyncDirCount.incr();
  }

  public void addDirectoryScannerDiskReportMs(long latency) {
    directoryScannerDiskReportMs.incr(latency);
    directoryScannerDiskReportCount.incr();
  }

  public void addDirectoryScannerLockWaitMs(long latency) {
    directoryScannerLockWaitMs.incr(latency);
    directoryScannerLockCount.incr();
  }

  public void addDirectoryScannerSortMs(long latency) {
    directoryScannerSortMs.incr(latency);
    directoryScannerSortCount.incr();
  }

  public void addDirectoryScannerLockHoldMs(long latency) {
    directoryScannerLockHoldMs.incr(latency);
  }

  public void incrDirectoryScannerDiffCount(long delta) {
    directoryScannerDiffCount.incr(delta);
  }

  public void addIbrSendAttemptMs(long latency) {
    ibrSendAttemptMs.incr(latency);
    ibrSendAttemptCount.incr();
  }

  public void incrIbrSendFailureCount() {
    ibrSendFailureCount.incr();
  }

  public void incrCreateRbwRollbackCleanupFailureCount() {
    createRbwRollbackCleanupFailureCount.incr();
  }

  public void addCreateRbwLockWaitMs(long latency) {
    createRbwLockWaitMs.incr(latency);
    createRbwLockCount.incr();
  }

  public void addCreateRbwLockHoldMs(long latency) {
    createRbwLockHoldMs.incr(latency);
  }

  public void addCreateRbwRollbackLockWaitMs(long latency) {
    createRbwRollbackLockWaitMs.incr(latency);
    createRbwRollbackLockCount.incr();
  }

  public void addCreateRbwRollbackLockHoldMs(long latency) {
    createRbwRollbackLockHoldMs.incr(latency);
  }

  public void addAppendLockWaitMs(long latency) {
    appendLockWaitMs.incr(latency);
    appendLockCount.incr();
  }

  public void addAppendLockHoldMs(long latency) {
    appendLockHoldMs.incr(latency);
  }

  public void addUpdateReplicaLockWaitMs(long latency) {
    updateReplicaLockWaitMs.incr(latency);
    updateReplicaLockCount.incr();
  }

  public void addUpdateReplicaLockHoldMs(long latency) {
    updateReplicaLockHoldMs.incr(latency);
  }
}
