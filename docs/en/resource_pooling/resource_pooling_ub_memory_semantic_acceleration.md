---
description: This document describes Resource Pooling UB Memory Semantic Acceleration in openGauss, covering topics such as Availability, Feature Overview, Benefits, Description, Enhancements, Constraints, and Dependencies.
keywords: [openGauss, Resource Pooling UB Memory Semantic Acceleration, features, Availability, Feature Overview]
---

# Resource Pooling UB Memory Semantic Acceleration

## Availability<a name="section15406143204715"></a>

This feature is introduced in the openGauss resource pooling architecture and applies only to the resource pooling architecture. The transaction snapshot shared memory direct-read acceleration capability has been available since openGauss 7.0.0. All cluster nodes must support the SuperPoD (UB) capability and provide the UBS Memory service and the ubs-atomic open-source library runtime environment.

## Feature Overview<a name="section740615433477"></a>

Based on the SuperPoD (UB) shared memory capability, openGauss provides memory semantic acceleration for the resource pooling architecture, mainly including the following two capabilities:

- **MES inter-node shared memory communication optimization (SHM transport mode)**: A SHM (Shared Memory) transport mode is added to the MES (Message Exchange Service) communication layer as a third inter-node communication mode alongside TCP and RDMA/UBC. Based on the SuperPoD UBS Memory service and the ub_dist_comm_queue (ubs-atomic library capability) distributed communication queue, the SHM mode establishes shared memory ring buffers between nodes to implement zero-copy message sending and receiving. The interconnect type, queue CPU binding, and transport performance statistics can all be configured through GUC parameters.
- **Transaction snapshot shared memory direct-read acceleration**: A shared memory acceleration channel is established for high-frequency transaction metadata such as CLOG, CSNLOG, Snapshot, and OldestXmin, optimizing the standby node's transaction status query and visibility determination from "message acquisition" to "shared memory direct read", reducing cross-node access latency, relieving the message processing pressure on the primary node, and improving transaction processing efficiency in resource pooling scenarios.

## Benefits<a name="section13406743164715"></a>

- Provides a UB shared memory-based underlying transport channel for MES inter-node communication in resource pooling scenarios, supporting low-latency cross-node message exchange in small-packet and high-frequency scenarios.
- Avoids protocol stack context switching and multiple memory copies. Compared with URMA, the protocol overhead is lower and the latency is better in small-packet and high-frequency scenarios, significantly reducing inter-node message transmission latency and improving throughput in small-packet and high-frequency scenarios.
- The cross-node latency for standby nodes to access transaction status and visibility information is significantly reduced, and the access efficiency of hot transaction paths is improved. Meanwhile, the pressure on the primary node to process DMS requests and broadcast synchronization is reduced, alleviating the message load in high-concurrency scenarios and improving the concurrency of multi-node reads and writes.
- Without changing the existing transaction semantics and exception handling framework, performance and reliability are balanced through the "shared memory first, DMS fallback" approach. SHM is mutually exclusive with the existing TCP and RDMA/UBC modes and does not change the behavior of existing transport modes or the MES message protocol.

## Description<a name="section16406154310471"></a>

### MES inter-node shared memory communication optimization (SHM transport mode)

- The SHM transport mode is implemented in the CBB MES module: each node creates a shared memory region and shared memory objects for nine ub_queue queues (priorities 0-7 and the prio6-mirror queue) through the UBS Memory API, maps the shared memory of other nodes in the cluster, and completes message sending and receiving, connection management, and disconnection cleanup based on ub_dist_comm_queue.
- A `DMS_CONN_MODE_SHM` connection mode and a `DMS_CS_TYPE_SHM` pipe type are added at the DMS layer, transferring configurations such as SHM queue CPU binding from openGauss-server to MES.
- At the openGauss-server layer, `ss_interconnect_type` is extended to support the SHM value, and `ss_shm_ub_comm_cpu_bind` (CPU affinity of the nine queues, in the format `[id,id,...]` or `[lo~hi]`) and `ss_mes_elapsed_switch` (MES time consumption statistics switch) are added. The preceding GUC parameters are of the PGC_POSTMASTER level and take effect only after a restart.
- In SHM mode, message receiving is driven by the internal callback thread of ub_dist_comm_queue, and no independent MES receiving thread is started. Messages with priority 6 are sent in rotation among the prio6, prio7, and prio6-mirror queues to relieve the pressure on the high-priority queue.
- Statistics including send latency (avg/max/min), send count, and receive count are supported for each ub_queue (0-8). After `ss_mes_elapsed_switch` is enabled, the statistics are written to the run log at an interval of about 10 seconds. This switch is disabled by default.

### Transaction snapshot shared memory direct-read acceleration

In resource pooling (one primary and multiple standbys) scenarios, the SuperPoD UB shared memory capability is used to establish acceleration channels for four types of transaction metadata transmitted between primary and standby nodes:

- **CLOG access acceleration**: The primary node maintains the CLOG shared memory cache synchronously when updating transaction status. When querying the committed, rolled-back, or in-progress status of a transaction, the standby node preferentially reads the shared memory and falls back to DMS if the read fails.
- **CSNLOG access acceleration**: The primary node maintains the CSNLOG shared memory cache synchronously when writing the transaction CSN. When determining transaction visibility, the standby node preferentially reads the CSN information in the shared memory and falls back to DMS if the read fails.
- **Snapshot access acceleration**: The primary node maintains the Snapshot shared memory slot synchronously when refreshing the latest MVCC snapshot. When obtaining a snapshot, the standby node preferentially reads xmin/xmax/csn in the shared memory and falls back to broadcast or DMS if the read fails.
- **OldestXmin synchronization acceleration**: The standby node periodically writes the local oldest_xmin to the specified slot in the primary node's shared memory. The primary node maintains the global OldestXmin based on the shared memory and the local status and falls back to DMS if the operation fails.
- **Reform scenario adaptation**: Rules for initialization, mapping, rebuild, hot cache copy, pre-warming, and invalidation of the shared memory in scenarios such as normal reform, switchover, and failover are defined to ensure controllable behavior of the feature during faults and role switchovers.

This feature does not change the disk format of CLOG or CSNLOG, does not change transaction visibility semantics, and does not add user-visible SQL interfaces. The existing DMS path is retained as the exception fallback mechanism of the shared memory path.

## Enhancements<a name="section1340684315478"></a>

- A SHM transport mode is added to the MES communication layer, which is optional alongside TCP and RDMA/UBC. Cross-node zero-copy message sending and receiving is implemented based on UB shared memory.
- Independent shared memory objects and ub_comm_queue handles for nine ub_queue queues are supported, as well as per-queue CPU binding. SHM transport performance statistics, inter-node shared memory mapping retries, and disconnection unmapping reliability mechanisms are added.
- CLOG/CSNLOG shared memory serves as the first-level hot cache across nodes, and the local SLRU cache is retained as the second-level cache within a node, without changing the original transaction status persistence sequence and recovery semantics.
- The Snapshot partition uses the "version + xmin/xmax/csn + version" double-read validation and leverages the up to 128-bit atomic read and write capability of SuperPoD shared memory to avoid reading partially written data.
- Hot cache migration from the old primary is supported in switchover and online failover scenarios, and SLRU pre-warming is supported in the startup_reform scenario. The shared memory lifecycle is managed automatically to minimize manual shared memory cleanup by users.

## Constraints<a name="section06531946143616"></a>

- This feature takes effect only in the openGauss resource pooling architecture. All cluster nodes must support the SuperPoD (UB) capability, and the UB dynamic library path must be configured in the database parameter file.
- This feature takes effect uniformly on all nodes in the cluster. Enabling the feature on only some nodes in the cluster is not supported.
- The SHM transport mode is enabled only when `ss_interconnect_type` is set to SHM. It is mutually exclusive with TCP and RDMA/UBC and does not affect other modes.
- This feature depends on the SuperPoD UBS Memory service and the ubs-atomic (ub_dist_comm_queue) dynamic library, which is loaded at runtime through dlopen.
- `enable_ub`, `ss_init_clog_size`, `ss_interconnect_type`, `ss_shm_ub_comm_cpu_bind`, `ss_mes_elapsed_switch`, and other interconnect-related configurations are static (PGC_POSTMASTER) and do not take effect dynamically. A cluster node restart is required after modification.
- The CLOG partition occupies about 8 GB, the CSNLOG partition occupies about 2 GB, and the OldestXmin and Snapshot partitions are aligned to a minimum granularity of 128 MB each. The total contiguous shared memory footprint is about 11 GB. Ensure that the SuperPoD has sufficient shared memory resources.
- The shared memory created by this feature is mainly used to accelerate the cache access of transaction and snapshot information. It is not cleaned up on exit to facilitate reuse on the next startup.
- Because SuperPoD shared memory mapping is subject to user permission constraints, the UID of the OS user must be the same on all cluster nodes when this feature is used.
- The `libstdc++.so.6` bundled in the installation package is not recommended. Use the dynamic library in the `/usr/lib64/` directory of the system. Otherwise, the startup may fail.
- If the shared memory mapping of the peer node fails, a maximum of 60 retries are performed at an interval of 1 second to tolerate differences in node startup timing. Before the shared memory of the peer node is ready, the corresponding pipe cannot be used for sending or receiving.
- Handling of SuperPoD memory failure scenarios depends on the implementation of related reliability functions at the OS layer, which are currently under adaptation and development. Handling of these scenarios is not yet included in this feature.
- SLRU pre-warming during primary node startup increases the startup duration. A larger `ss_init_clog_size` value results in higher pre-warming overhead. In online failover and switchover scenarios, the new primary copies the old primary's shared memory to avoid cold start, which increases the RTO time.

## Dependencies<a name="section8406643144716"></a>

- **Hardware dependency**: All cluster nodes must support the SuperPoD (UB) shared memory capability.
- **Software dependency**: Depends on the shared memory creation and mapping capability provided by the UBS Memory service, the ubs-atomic (ub_dist_comm_queue) communication queue library, and the transaction status synchronization fallback mechanism provided by the DMS component in resource pooling scenarios.
- **Parameter dependency**: The master switch `enable_ub` of transaction snapshot shared memory direct-read acceleration must be set to on. `ss_init_clog_size` is used to adjust the upper limit of the CLOG/CSNLOG startup pre-warming window. For the SHM transport mode, set `ss_interconnect_type` to SHM, and you can use `ss_shm_ub_comm_cpu_bind` and `ss_mes_elapsed_switch` to adjust the queue CPU binding and transport performance statistics.
- Coordinated modification of three repositories (CBB, DMS, and openGauss-server) is involved, and no independent deliverable is provided.

## Basic Principles<a name="section8406643144717"></a>

This feature adopts a layered solution: "the local persistence path is unchanged, SuperPoD shared memory is preferentially accessed, and DMS is used as the fallback".

- **Shared memory management layer (SHM transport)**: Based on the UBS Memory API, a named region (`region_mes_<user>_<index>`) and per-queue shared memory objects (`shm_mes_<user>_<index>_<queue_idx>`) are created on each node. The segment is divided into a Boot area and a Ring area (128 MiB aligned), and the shared memory of the local node and peer nodes is mapped to the local address space.
- **Communication queue layer**: Based on ub_dist_comm_queue, ring buffers are initialized for each priority queue and MES command callbacks are registered. When sending, `ub_comm_queue_send` is called to write the message to the Ring Buffer of the target node. Receiving is driven by the internal callback thread of the queue and delivered to the MES message processing flow.
- **Transaction cache shared memory organization**: Each node creates a fixed-length contiguous shared memory block (named `ub_<inst_id>_<user_id>_txn_cache`), which is divided by offset into a control block, CLOG area, CSNLOG area, OldestXmin area, and Snapshot area. All nodes map the shared memory of the primary node and remap the shared memory of the new primary node after a switchover.
- **Access path**: When a standby node accesses transaction metadata, it preferentially reads the primary node's shared memory and returns the result directly on a hit. If the data is not found, the validation fails, a reform is in progress, or the shared memory is unavailable, the access falls back to the existing DMS link.

## Usage Guide<a name="section8406643144718"></a>

### Parameter Configuration

| Parameter | Type/GUC Level | Default Value | Value Range | Effective Mode | Description |
| --- | --- | --- | --- | --- | --- |
| enable_ub | bool / PGC_POSTMASTER | off | on/off | Takes effect after restart | Master switch of transaction snapshot shared memory direct-read acceleration. After it is enabled, resource pooling nodes initialize the UB shared domain, transaction shared memory, and four types of partitions during startup, and enable the "shared memory first, DMS fallback" acceleration logic on the transaction access paths of the primary and standby nodes. |
| ss_init_clog_size | int(kB) / PGC_POSTMASTER | 0 | 0 ~ 1048576 | Takes effect after restart | Controls the upper limit of the CLOG/CSNLOG startup pre-warming window in the startup_reform scenario. A larger value indicates a higher hot transaction hit rate after the switchover but a longer tail recovery time. A smaller value indicates faster recovery but a more obvious cold start ramp-up. |
| ss_interconnect_type | string / PGC_POSTMASTER | TCP | TCP, RDMA, SHM | Takes effect after restart | MES communication protocol type. When it is set to SHM, SuperPoD UB shared memory interconnection is enabled. |
| ss_shm_ub_comm_cpu_bind | string / PGC_POSTMASTER | "" (empty string) | Format `[id,id,...]` or `[lo~hi]` | Takes effect after restart | CPU affinity configuration of the nine ub_queue queues in SHM mode. If the parameter is not configured or fails to be parsed, the corresponding queues are not bound to CPUs. |
| ss_mes_elapsed_switch | bool / PGC_POSTMASTER | off | on/off | Takes effect after restart | MES time consumption statistics switch. After it is enabled, the send latency (avg/max/min), send count, and receive count are collected for each ub_queue and written to the run log at an interval of about 10 seconds. |

For details about the preceding parameters, see [Resource Pooling Parameters](https://docs.opengauss.org/en/docs/7.0.0/database_reference/resource_pooling_parameters.html).

### Configuration Policy

1. **Deployment and startup**: To use transaction snapshot shared memory direct-read acceleration, set `enable_ub = on`. You can set `ss_init_clog_size` as required or retain the default value.
2. If unknown residual shared memory is found during the first startup, run the `ubsectl delete memory -t share --name xxx` command to clear the memory to prevent access to incorrect residual memory blocks.
3. Due to the dependency file restriction described in the constraints, after the cluster environment is installed through the gs_install script, search for the libstdc++.so.6 file in the openGauss directory and use the mv or rm command to back it up or delete it so that gaussdb automatically links to the system library file.
4. This feature depends on the UBS Memory dynamic library component. Therefore, you need to add a file path parameter to the system parameter configuration, for example, `ubs_mem_path = '/usr/local/ubs_mem/lib/libubsmem_sdk.so'`. The actual path depends on the UB installation settings.
5. **Enabling the SHM transport mode**: Set `ss_interconnect_type = 'SHM'`. You can configure `ss_shm_ub_comm_cpu_bind` to set the queue CPU affinity as required, or set `ss_mes_elapsed_switch = on` to enable transport performance statistics. The SHM mode is mutually exclusive with TCP and RDMA/UBC. Before enabling it, ensure that the UBS Memory and ub_dist_comm_queue runtime environments are deployed and available on all cluster nodes.

### Parameter Linkage Constraints

- `enable_ub` is the prerequisite switch of transaction snapshot shared memory direct-read acceleration. Only when it is enabled do the other related parameters have practical meaning.
- `ss_init_clog_size` takes effect only in the primary node startup scenario. Pre-warming is not triggered in normal reform, switchover, or online failover scenarios.
- `ss_shm_ub_comm_cpu_bind` and `ss_mes_elapsed_switch` take effect only when `ss_interconnect_type` is set to SHM.

## Usage Scenarios<a name="section8406643144719"></a>

- In a resource pooling cluster with one primary and multiple standbys, when standby nodes execute a large number of read-only queries and frequently need to determine transaction visibility, CLOG/CSNLOG shared memory direct read can significantly reduce the cross-node round-trip overhead of a single transaction status query and accelerate snapshot acquisition on standby nodes.
- In scenarios where small packets are frequently exchanged between MES nodes in a resource pooling cluster, for example, DMS/MES collaboration paths that are sensitive to cross-node message latency and have a high communication frequency.
- In deployment scenarios where a SuperPoD is deployed and shared memory is expected to replace TCP or URMA as the underlying MES interconnect.
