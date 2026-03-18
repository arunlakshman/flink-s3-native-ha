# FLIP-XXX: S3 High Availability for Flink

## Status

| Discussion thread | [TBD - mailing list thread] |
| ----------------- | --------------------------- |
| Vote thread       | [TBD - voting thread]       |
| JIRA              | [TBD - JIRA ticket]         |
| Release           | [TBD - target release]      |

Please keep the discussion on the mailing list rather than commenting on the wiki (wiki discussions get unwieldy fast).

## Abstract

This FLIP proposes a native S3-based High Availability (HA) service for Apache Flink that eliminates the need for ZooKeeper in lightweight deployments. The implementation uses **S3 conditional PUT operations with ETags** to provide atomic leader election, lease-based leadership management, and consistent metadata storage. This solution is designed for single-job clusters, single JobManager setups, and cloud-native deployments where ZooKeeper's operational overhead is disproportionate to the workload. The S3 HA service is fully compatible with all Flink deployment modes (Standalone, YARN, Kubernetes) and coexists with existing ZooKeeper-based HA.

## Motivation

### Problem Statement

Flink's current High Availability implementation requires ZooKeeper for leader election and metadata coordination. While ZooKeeper provides robust distributed consensus, it introduces significant operational overhead that is often disproportionate for modern cloud-native deployments:

| Deployment Pattern | ZooKeeper Overhead | S3 HA Benefit |
|--------------------|-------------------|---------------|
| Single-job clusters | 3+ ZK nodes for one job | Zero additional infrastructure |
| Kubernetes deployments | ZK StatefulSet + PVCs | S3 already available |
| Ephemeral/batch jobs | Persistent ZK for short-lived jobs | Pay-per-use S3 storage |
| Single JobManager setups | Full ZK quorum unnecessary | Lightweight lease-based HA |

### Target Use Cases

This proposal is primarily designed for **lightweight clusters** where users want to avoid ZooKeeper's operational complexity:

- **Single-job clusters**: Modern cloud-native deployments (like Flink on Kubernetes) often follow a "one cluster per job" model
- **Single JobManager setups**: Deployments that don't require multiple standby JobManagers but still need persistent HA metadata for recovery
- **Ephemeral/batch workloads**: Short-lived jobs where ZooKeeper setup cost exceeds job runtime

### Key Benefits

1. **Eliminate ZooKeeper dependency**: Remove the need for ZooKeeper cluster management, reducing operational overhead and infrastructure costs
2. **Simplified deployment**: S3 is often already available in production environments, eliminating the need for additional infrastructure components
3. **Cost efficiency**: S3 storage is typically more cost-effective than maintaining a dedicated ZooKeeper cluster
4. **Scalability**: S3 provides virtually unlimited storage capacity for HA metadata
5. **Multi-deployment support**: Works across all Flink deployment modes (Standalone, YARN, Kubernetes)

### Why S3 Works for HA

S3 provides the necessary primitives for implementing distributed coordination:

| Capability | S3 Feature | HA Use Case |
|------------|-----------|-------------|
| Atomic writes | Conditional PUT (`If-None-Match: "*"`) | Leader election contention |
| Compare-and-swap | Conditional PUT (`If-Match: "{ETag}"`) | Lease renewal, atomic counters |
| Strong consistency | Read-after-write consistency | Immediate visibility of leader changes |
| Durability | 99.999999999% (11 9's) | HA metadata persistence |

**Limitations addressed by this design:**

- **No native leader election**: Implemented via lease-based mechanism with ETag-guarded updates
- **No push notifications**: Polling with configurable intervals (future: S3 Event Notifications)
- **Higher latency than ZK**: Acceptable for leader election (not on critical path)

## Proposed Change

### Architecture Overview

The S3 HA implementation replaces ZooKeeper with S3 as the coordination backend while maintaining full compatibility with Flink's `HighAvailabilityServices` interface.

```mermaid
flowchart TB
    subgraph FlinkCluster[Flink Cluster]
        JM1[JobManager 1<br/>Leader]
        JM2[JobManager 2<br/>Standby]
        TM1[TaskManager 1]
        TM2[TaskManager 2]
    end
    
    subgraph S3Bucket[S3 Bucket: flink-ha]
        Leader[leader/<br/>Election Objects]
        Jobs[jobs/<br/>Checkpoint Metadata]
        Graphs[jobgraphs/<br/>Job Graph Refs]
    end
    
    JM1 -->|Lease Renewal<br/>If-Match: ETag| Leader
    JM2 -->|Poll + Takeover<br/>on Expiry| Leader
    TM1 -->|Poll Leader Address| Leader
    TM2 -->|Poll Leader Address| Leader
    JM1 -->|Checkpoint Counter<br/>Atomic Increment| Jobs
    JM1 -->|Store Job Graph Ref| Graphs
```

**Design Principles:**

- **S3 objects as key-value store**: Each HA component uses S3 object keys to store metadata
- **ETag-based atomic operations**: Conditional PUTs with ETags for leader election and atomic updates
- **Lease-based leader election**: Timestamps + durations in object content, validated on read
- **Periodic heartbeat updates**: Leaders renew leases by updating the lease timestamp

### Component Summary

| Flink HA Component | S3 Implementation | S3 Object Path |
|--------------------|-------------------|----------------|
| `LeaderElectionService` | `S3LeaderElectionDriver` | `leader/{component}` |
| `LeaderRetrievalService` | `S3LeaderRetrievalDriver` | `leader/{component}` (read-only) |
| `SubmittedJobGraphStore` | `S3SubmittedJobGraphStore` | `jobgraphs/{job-id}` |
| `CheckpointRecoveryFactory` | `S3CheckpointRecoveryFactory` | `jobs/{job-id}/checkpoints/` |
| `RunningJobsRegistry` | `S3RunningJobsRegistry` | `jobs/{job-id}/status` |

### Implementation Details

#### 1. S3HaServicesFactory

New factory class implementing `HighAvailabilityServicesFactory`:

- **Location**: `org.apache.flink.runtime.highavailability.S3HaServicesFactory`
- **Configuration**: `high-availability: org.apache.flink.runtime.highavailability.S3HaServicesFactory`
- **Storage path**: `high-availability.storageDir: s3://bucket-name/flink-ha`

#### 2. S3LeaderElectionDriver

The leader election uses a state machine with three states: `CONTENDING`, `LEADER`, and `FOLLOWER`. All transitions are guarded by S3 conditional PUT operations.

**State Machine:**

```
                    ┌─────────────────────────────────────────┐
                    │              CONTENDING                 │
                    │  (Attempting to create leader object)   │
                    └─────────────────────────────────────────┘
                           │                    │
          PUT If-None-Match: "*"    PUT If-None-Match: "*"
               SUCCESS                    FAILS (412)
                   │                          │
                   ▼                          ▼
    ┌──────────────────────┐    ┌──────────────────────────────┐
    │        LEADER        │    │          FOLLOWER            │
    │  (Owns lease, has    │    │  (Polling for leader info,   │
    │   current ETag)      │    │   watching for expiration)   │
    └──────────────────────┘    └──────────────────────────────┘
           │       │                    │           │
    Renewal Success │           Lease Expired       │ Leader Changed
    (If-Match OK)   │           (If-Match OK)       │ (New address)
           │        │                   │           │
           ▼        ▼                   ▼           ▼
        LEADER   FOLLOWER            LEADER     FOLLOWER
                (If-Match 412)                  (Notify listeners)
```

**Algorithm Steps:**

1. **Contention Phase**: `PUT` with `If-None-Match: "*"` - first writer wins
2. **Leader Lease Renewal**: `PUT` with `If-Match: "{ETag}"` - atomic update
3. **Follower Monitoring**: `GET` + parse lease timestamp, check expiration
4. **Follower Takeover**: `PUT` with `If-Match: "{ExpiredETag}"` - race to acquire

**Leader Object Content:**

```json
{
  "leaderAddress": "jobmanager1.example.com:6123",
  "leaderSessionId": "550e8400-e29b-41d4-a716-446655440000",
  "leaseTimestamp": 1704067200000,
  "leaseDuration": 15000,
  "component": "resource_manager",
  "clusterId": "my-cluster",
  "data": "rO0ABXNyADxvcmcuYXBhY2hlLmZsaW5rLnJ1bnRpbWUuaGlnaGF2YWlsYWJpbGl0eS5zMy5TM0xlYWRlckluZm9ybWF0aW9uAAAAAAAAAAECAAV..."
}
```

The `data` field contains a **base64-encoded binary blob** with the serialized Flink object, consistent with `ZooKeeperStateHandleStore` and `KubernetesStateHandleStore`. This allows reuse of existing serialization infrastructure while the other JSON fields provide human-readable metadata for debugging and inspection.

**Timing Parameters:**

| Parameter | Default | Description |
|-----------|---------|-------------|
| `leaseDuration` | 15s | How long a lease is valid after `leaseTimestamp` |
| `renewInterval` | 5s | How often the leader renews the lease |
| `pollInterval` | 2s | How often followers check for leader changes |

**Safety Invariant**: `renewInterval < leaseDuration / 2` ensures the leader can tolerate at least one missed renewal before the lease expires.

#### 3. S3LeaderRetrievalDriver

- Polls S3 leader object for active leader address
- Uses S3 object metadata (LastModified) to detect leader changes
- Implements exponential backoff for polling to reduce S3 API calls
- Falls back to cached address if S3 is temporarily unavailable

#### 4. S3SubmittedJobGraphStore

- Stores job graph location references in S3
- Object key: `s3://bucket/flink-ha/{cluster-id}/jobgraphs/{job-id}`
- Content: JSON with DFS path to actual job graph
- Uses `If-None-Match: "*"` to prevent duplicate job submissions

#### 5. S3CheckpointRecoveryFactory

**Checkpoint ID Counter** uses optimistic concurrency control (OCC) with S3 conditional PUT:

```
┌─────────────────────────────────────────────────────────────────┐
│                    getAndIncrement()                            │
├─────────────────────────────────────────────────────────────────┤
│  1. GET counter object → parse value + ETag                     │
│  2. PUT (value + 1) with If-Match: ETag                         │
│     - 200 OK → return old value (success)                       │
│     - 412 Conflict → retry with backoff                         │
└─────────────────────────────────────────────────────────────────┘
```

**Completed Checkpoints:**

- Object key: `s3://bucket/flink-ha/{cluster-id}/jobs/{job-id}/checkpoints/{checkpoint-id}`
- Uses `If-None-Match: "*"` to prevent duplicate checkpoint metadata writes

### Threading Model

The S3 HA implementation uses a single-threaded `ScheduledExecutorService` for all coordination tasks:

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                              S3HighAvailabilityServices                         │
├─────────────────────────────────────────────────────────────────────────────────┤
│  ┌───────────────────────────────────────────────────────────────────────────┐  │
│  │              Coordination Executor (ScheduledExecutorService)             │  │
│  │                     Thread: flink-s3-ha-coordination                      │  │
│  │                          (Single-threaded, Daemon)                        │  │
│  ├───────────────────────────────────────────────────────────────────────────┤  │
│  │  ┌─────────────────────────┐      ┌────────────────────────────────────┐  │  │
│  │  │   Lease Renewal Task    │      │    Leader Retrieval Polling Task   │  │  │
│  │  │  (scheduleAtFixedRate)  │      │      (scheduleWithFixedDelay)      │  │  │
│  │  └─────────────────────────┘      └────────────────────────────────────┘  │  │
│  └───────────────────────────────────────────────────────────────────────────┘  │
│                                                                                 │
│  ┌───────────────────────────────────────────────────────────────────────────┐  │
│  │                    S3 Async Client (AWS SDK v2)                           │  │
│  │              (Netty-based, non-blocking IO for HTTP)                      │  │
│  └───────────────────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────────────┘
```

**Design Rationale:**

- **Single-threaded executor**: Simplifies concurrency; all state machine transitions are serialized
- **Daemon threads**: Ensures JVM shutdown is not blocked
- **AWS SDK v2 Async Client**: Non-blocking I/O prevents S3 latency from starving the coordinator

**Lifecycle and Graceful Shutdown:**

1. Cancel all scheduled tasks
2. Await executor termination (with timeout)
3. Close S3 client (release HTTP connections)
4. Notify contenders of leadership revocation

### S3 Client Configuration

- **SDK**: AWS SDK for Java v2 (async client)
- **Compatibility**: AWS S3 and S3-compatible storage (MinIO, etc.)
- **Credentials**: IAM roles, access keys, session tokens, custom providers (`fs.s3a` style)
- **Security**: SSE-S3, SSE-KMS encryption; VPC endpoints for private access

## New or Changed Public Interfaces

### Configuration Options

```properties
# Enable S3 HA
high-availability: org.apache.flink.runtime.highavailability.S3HaServicesFactory
high-availability.storageDir: s3://flink-ha-bucket/flink-ha

# S3-specific configurations
s3.ha.endpoint: https://s3.amazonaws.com  # Optional, for S3-compatible storage
s3.ha.region: us-east-1                    # Optional, AWS region
s3.ha.access-key: ${AWS_ACCESS_KEY_ID}     # Optional, from env or credentials
s3.ha.secret-key: ${AWS_SECRET_ACCESS_KEY} # Optional, from env or credentials
s3.ha.aws.credentials.provider: org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider
s3.ha.path-style: false                    # Use virtual-hosted-style URLs

# Leader election settings
s3.ha.leader.lease-duration: 15000         # Lease duration in milliseconds
s3.ha.leader.renew-interval: 5000          # Lease renewal interval
s3.ha.leader.retry-interval: 1000          # Retry interval for leader election

# Polling settings
s3.ha.retrieval.poll-interval: 2000        # Polling interval for leader retrieval
s3.ha.retrieval.max-backoff: 30000         # Maximum backoff for polling

# Threading settings
s3.ha.coordination.shutdown-timeout: 10000 # Timeout for executor shutdown (ms)
s3.ha.s3-operation.timeout: 30000          # Timeout for S3 operations (ms)
```

### Usage Examples

#### Standalone Cluster

**flink-conf.yaml:**

```yaml
high-availability: org.apache.flink.runtime.highavailability.S3HaServicesFactory
high-availability.storageDir: s3://my-flink-bucket/flink-ha
s3.ha.region: us-west-2
restart-strategy: fixed-delay
restart-strategy.fixed-delay.attempts: 10
```

#### YARN Deployment

```bash
./bin/flink run -m yarn-cluster \
  -Dhigh-availability=org.apache.flink.runtime.highavailability.S3HaServicesFactory \
  -Dhigh-availability.storageDir=s3://my-flink-bucket/flink-ha \
  -Drestart-strategy=fixed-delay \
  -Drestart-strategy.fixed-delay.attempts=10 \
  ./examples/streaming/StateMachineExample.jar
```

#### Kubernetes Deployment

**Native Kubernetes:**

```bash
./bin/flink run-application -t kubernetes-application \
  -Dkubernetes.cluster-id=k8s-s3-ha-app1 \
  -Dhigh-availability=org.apache.flink.runtime.highavailability.S3HaServicesFactory \
  -Dhigh-availability.storageDir=s3://my-flink-bucket/flink-ha \
  -Drestart-strategy=fixed-delay \
  -Drestart-strategy.fixed-delay.attempts=10 \
  local:///opt/flink/examples/streaming/StateMachineExample.jar
```

**Standalone on Kubernetes (ConfigMap):**

```yaml
data:
  flink-conf.yaml: |+
    kubernetes.cluster-id: standalone-k8s-s3-ha-app1
    high-availability: org.apache.flink.runtime.highavailability.S3HaServicesFactory
    high-availability.storageDir: s3://my-flink-bucket/flink-ha
    restart-strategy: fixed-delay
    restart-strategy.fixed-delay.attempts: 10
```

## Migration Plan and Compatibility

### Compatibility

- **New feature**: No breaking changes to existing HA implementations
- **Coexistence**: S3 HA can coexist with ZooKeeper HA in the same Flink distribution
- **Backward compatible**: Existing ZooKeeper HA configurations continue to work

### Migration from ZooKeeper

1. **Pre-migration**: Ensure all jobs have recent checkpoints
2. **Configuration update**: Change `high-availability` factory class and `high-availability.storageDir`
3. **Data migration** (optional): Script to migrate HA metadata from ZooKeeper to S3
4. **Rolling restart**: Restart Flink cluster with new configuration
5. **Verification**: Verify jobs recover from checkpoints

### Deprecation

- No deprecation of existing HA services
- S3 HA is an additional option, not a replacement

## Rejected Alternatives

### S3 with DynamoDB Conditional Updates

**Rejected because:**

- AWS-specific solution, not portable to other cloud providers or on-premises
- Adds another service dependency (DynamoDB)
- Increases operational complexity and cost
- S3 ETags provide sufficient atomicity for our use case

### Pure S3 Without ETag-Based Coordination

**Rejected because:**

- Without conditional writes, concurrent leader elections would cause split-brain
- No way to ensure atomic transitions between leaders
- Lease renewal conflicts could not be detected
- S3's strong consistency alone is insufficient for distributed coordination

### S3 Event Notifications as Primary Mechanism

**Rejected because:**

- S3 Event Notifications have inherent delivery latency (seconds)
- Notifications are not guaranteed to be delivered exactly once
- Additional infrastructure required (SQS/SNS/Lambda)
- Polling with conditional PUT provides stronger consistency guarantees
- *Note: Event notifications may be added as an optimization in future*

### Kubernetes ConfigMaps for HA Metadata

**Rejected because:**

- Would only work on Kubernetes deployments
- S3 provides broader deployment compatibility (YARN, Standalone, etc.)
- ConfigMap size limits (1MB) may constrain large metadata
- S3 offers better durability guarantees

## References

- [FLIP-144: Native Kubernetes HA for Flink](https://cwiki.apache.org/confluence/display/FLINK/FLIP-144%3A+Native+Kubernetes+HA+for+Flink)
- [AWS S3 Conditional PUT Documentation](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html)
- [Flink High Availability Services](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/checkpoints/#high-availability)

---

# Appendices

## Appendix A: S3 Conditional PUT Deep Dive

S3 Conditional PUT is the **core primitive** that enables this entire HA implementation. Unlike ZooKeeper which provides atomic znodes and ephemeral nodes, S3 provides atomicity through **HTTP conditional headers** on PUT requests.

### What is S3 Conditional PUT?

AWS S3 supports conditional writes using standard HTTP headers. When you issue a `PutObject` request, you can include conditions that must be satisfied for the write to succeed:

| Header | Condition | S3 Response on Failure |
|--------|-----------|------------------------|
| `If-None-Match: "*"` | Object must NOT exist | `412 Precondition Failed` |
| `If-Match: "{ETag}"` | Object's current ETag must match | `412 Precondition Failed` |

**ETag** is an opaque identifier assigned by S3 to each object version. Every successful PUT returns a new ETag. This provides a version token for optimistic concurrency control.

### Primitive 1: Atomic Create (If-None-Match: "*")

Used for **initial leader contention**. Multiple JobManagers race to create the leader object:

```
PUT /flink-ha/my-cluster/leader/resource_manager HTTP/1.1
Host: bucket.s3.amazonaws.com
If-None-Match: *
Content-Type: application/json

{"leaderAddress": "jm1:6123", "leaseTimestamp": 1704067200000, "leaseDuration": 15000}
```

**Possible outcomes:**

1. **Success (HTTP 200)**: The object did not exist. This JobManager is now the leader. The response includes an `ETag` header (e.g., `"a1b2c3d4"`).
2. **Failure (HTTP 412 Precondition Failed)**: Another JobManager already created the object. This JobManager becomes a follower.

This is semantically equivalent to ZooKeeper's `create()` with `CreateMode.EPHEMERAL` - only one creator succeeds.

### Primitive 2: Atomic Update (If-Match: "{ETag}")

Used for **lease renewal** and **atomic counters**. The update only succeeds if no other process has modified the object since we last read it:

```
PUT /flink-ha/my-cluster/leader/resource_manager HTTP/1.1
Host: bucket.s3.amazonaws.com
If-Match: "a1b2c3d4"
Content-Type: application/json

{"leaderAddress": "jm1:6123", "leaseTimestamp": 1704067205000, "leaseDuration": 15000}
```

**Possible outcomes:**

1. **Success (HTTP 200)**: The ETag matched. Our update was applied atomically. A new ETag is returned (e.g., `"e5f6g7h8"`).
2. **Failure (HTTP 412 Precondition Failed)**: The ETag did not match - another process updated the object. We must re-read and retry (or step down if we're a leader that lost ownership).

This is the S3 equivalent of a **Compare-And-Swap (CAS)** operation.

### How Flink HA Uses These Primitives

| Flink HA Operation | S3 Primitive Used | Details |
|--------------------|-------------------|---------|
| Leader Contention | `If-None-Match: "*"` | First JM to create object wins |
| Lease Renewal | `If-Match: "{ETag}"` | Leader updates timestamp atomically |
| Lease Takeover | `If-Match: "{ETag}"` | Follower overwrites expired lease |
| Checkpoint Counter Increment | `If-Match: "{ETag}"` | Read-modify-write with CAS |
| Job Graph Registration | `If-None-Match: "*"` | Prevent duplicate job submissions |

### Leader Election Flow

```mermaid
sequenceDiagram
    participant JM1 as JobManager 1
    participant S3 as S3 Bucket
    participant JM2 as JobManager 2

    Note over JM1, JM2: Phase 1 - Initial Election
    JM1->>S3: PUT leader/ with If-None-Match: *
    S3-->>JM1: 200 OK, ETag: E1
    Note right of JM1: JM1 is Leader
    
    JM2->>S3: PUT leader/ with If-None-Match: *
    S3-->>JM2: 412 Precondition Failed
    Note right of JM2: JM2 is Follower

    Note over JM1, S3: Phase 2 - Lease Renewal
    JM1->>S3: PUT leader/ with If-Match: E1
    S3-->>JM1: 200 OK, ETag: E2
    Note right of JM1: Lease renewed
    
    Note over JM1, JM2: Phase 3 - Leader Failure
    Note right of JM1: JM1 crashes or network partition
    Note right of JM2: Polling detects: leaseTimestamp + leaseDuration < now
    
    Note over JM2, S3: Phase 4 - Takeover
    JM2->>S3: GET leader/
    S3-->>JM2: 200 OK, ETag: E2, content shows expired lease
    JM2->>S3: PUT leader/ with If-Match: E2
    S3-->>JM2: 200 OK, ETag: E3
    Note right of JM2: JM2 is New Leader
    
    Note over JM1, S3: Phase 5 - Zombie Fencing
    Note right of JM1: JM1 recovers, tries to renew
    JM1->>S3: PUT leader/ with If-Match: E2
    S3-->>JM1: 412 Precondition Failed
    Note right of JM1: JM1 steps down - fenced out
```

### Fencing and Split-Brain Prevention

The ETag mechanism provides **natural fencing** against "zombie" leaders:

1. **Leader A** holds leadership with `ETag: E1`
2. **Leader A** experiences a network partition or GC pause
3. **Leader B** detects the expired lease, takes over with `If-Match: E1` → success, gets `ETag: E2`
4. **Leader A** recovers, tries to renew with `If-Match: E1` → **412 Precondition Failed**
5. **Leader A** knows it has been fenced out and must step down

This is the critical safety property: a "zombie" leader cannot accidentally overwrite the new leader's data because its stale ETag will be rejected.

### Error Handling Strategy

| S3 Response | Meaning | Action |
|-------------|---------|--------|
| `200 OK` | Operation succeeded | Update local ETag, continue |
| `412 Precondition Failed` | Conflict detected | Re-read object, decide: retry or step down |
| `404 Not Found` | Object doesn't exist (on GET) | Leader hasn't been elected yet; contend for leadership |
| `503 Service Unavailable` | S3 throttling | Exponential backoff, retry |
| `5xx` errors | Transient S3 issues | Exponential backoff, retry |

### AWS SDK v2 Implementation

```java
// Atomic create: If-None-Match: "*"
PutObjectRequest createRequest = PutObjectRequest.builder()
    .bucket(bucketName)
    .key(leaderKey)
    .ifNoneMatch("*")  // Only succeed if object doesn't exist
    .contentType("application/json")
    .build();

try {
    PutObjectResponse response = s3Client.putObject(createRequest, 
        RequestBody.fromString(leaderInfoJson));
    String newETag = response.eTag();
    // We are now the leader
} catch (S3Exception e) {
    if (e.statusCode() == 412) {
        // Another JM is already leader - become follower
    } else {
        throw e;
    }
}

// Atomic update: If-Match: "{currentETag}"
PutObjectRequest updateRequest = PutObjectRequest.builder()
    .bucket(bucketName)
    .key(leaderKey)
    .ifMatch(currentETag)  // Only succeed if ETag matches
    .contentType("application/json")
    .build();

try {
    PutObjectResponse response = s3Client.putObject(updateRequest, 
        RequestBody.fromString(updatedLeaderInfoJson));
    currentETag = response.eTag();
    // Lease renewed successfully
} catch (S3Exception e) {
    if (e.statusCode() == 412) {
        // Lost leadership - another JM took over
        revokeLeadership();
    } else {
        throw e;
    }
}
```

### Comparison with ZooKeeper Primitives

| ZooKeeper | S3 Conditional PUT | Notes |
|-----------|-------------------|-------|
| `create(path, EPHEMERAL)` | `PUT` with `If-None-Match: "*"` | S3 requires explicit lease management |
| `setData(path, version)` | `PUT` with `If-Match: "{ETag}"` | Semantically equivalent |
| `getData()` | `GET` (returns ETag in header) | S3 provides ETag for next CAS |
| Ephemeral nodes (auto-delete on session loss) | Lease expiration + follower takeover | Manual implementation required |
| Watches (push notifications) | Polling (or SNS events) | S3 doesn't support watches natively |

The key difference is that S3 requires **explicit lease management** since there's no session concept.

## Appendix B: S3 Rate Limits Analysis

To ensure the viability of S3 as an HA backend, we performed a back-of-the-envelope calculation based on standard S3 request limits (per prefix):

- **3,500 PUT/COPY/POST/DELETE** requests per second
- **5,500 GET/HEAD** requests per second

### Per-Cluster Estimates (assuming 1 Job)

1. **Leader Heartbeats (PUTs):**
   - 4 components (RM, Dispatcher, JM, Rest) renewing every 5s
   - $4 \text{ components} / 5\text{s} = \mathbf{0.8 \text{ PUTs/sec}}$

2. **Leader Retrieval Polling (GETs):**
   - Assuming 100 TaskManagers polling the JM leader every 2s
   - $100 \text{ TMs} / 2\text{s} = \mathbf{50 \text{ GETs/sec}}$

3. **Checkpointing (PUTs):**
   - 1 Counter increment + 1 Metadata write per checkpoint
   - At a 10s checkpoint interval: $2 \text{ operations} / 10\text{s} = \mathbf{0.2 \text{ PUTs/sec}}$

**Total for one cluster:** ~1.0 PUTs/sec and 50 GETs/sec. This is <0.1% of the PUT limit and ~1% of the GET limit.

### Scaling to Multiple Clusters/Jobs

- **PUT Bottleneck (3,500/sec):**
  - With 10s checkpointing, S3 can support ≈17,500 concurrent jobs per prefix
  - With aggressive 1s checkpointing, this drops to ≈1,750 jobs

- **GET Bottleneck (5,500/sec):**
  - With 100 TMs per job polling every 2s, a single prefix supports ≈110 concurrent jobs
  - **Optimization:** Increasing `s3.ha.retrieval.poll-interval` to 10s would increase capacity to ≈550 jobs

### Conclusion

S3 rate limits are more than sufficient for small to medium Flink deployments. For very large-scale multi-tenant environments (hundreds of jobs in one bucket), users should:

1. Use different S3 prefixes/buckets per cluster to distribute load
2. Tune polling intervals and lease durations
3. Consider future S3 Event-driven retrieval to eliminate polling GETs

## Appendix C: S3 Storage Specification

### Overall S3 Bucket Structure

```
s3://bucket-name/
└── flink-ha/                          # Root HA directory (from high-availability.storageDir)
    └── {cluster-id}/                  # Cluster identifier (e.g., "standalone-k8s-s3-ha-app1")
        ├── leader/                    # Leader election objects
        │   ├── resource_manager       # ResourceManager leader
        │   ├── dispatcher             # Dispatcher leader
        │   ├── rest_server            # REST server leader
        │   └── {job-id}               # JobManager leader for specific job
        ├── jobgraphs/                 # Submitted job graphs (location references)
        │   ├── {job-id-1}            # Job ID (UUID format)
        │   ├── {job-id-2}
        │   └── ...
        └── jobs/                      # Job-specific metadata
            └── {job-id}/
                └── checkpoints/       # Checkpoint metadata
                    ├── checkpoint_id_counter # Job-specific checkpoint counter
                    ├── {checkpoint-id-1}     # Checkpoint metadata (long integer)
                    ├── {checkpoint-id-2}
                    └── ...
```

### Detailed Object Formats

All S3 objects use **JSON format** with a `data` field containing a **base64-encoded binary blob**. This is consistent with `ZooKeeperStateHandleStore` and `KubernetesStateHandleStore`, allowing reuse of existing Flink serialization infrastructure while providing human-readable metadata for debugging and inspection.

**1. Leader Election Object** (`leader/{component-name}`)

```json
{
  "leaderAddress": "jobmanager1.example.com:6123",
  "leaderSessionId": "550e8400-e29b-41d4-a716-446655440000",
  "leaseTimestamp": 1704067200000,
  "leaseDuration": 15000,
  "component": "resource_manager",
  "clusterId": "my-cluster",
  "data": "rO0ABXNyADxvcmcuYXBhY2hlLmZsaW5rLnJ1bnRpbWUuaGlnaGF2YWlsYWJpbGl0eS5zMy5TM0xlYWRlckluZm9ybWF0aW9uAAAAAAAAAAECAAV..."
}
```

Object Metadata:
- `ETag`: Used for conditional PUT operations (atomic compare-and-swap)
- `LastModified`: Timestamp of last update (used for lease validation)

**2. Submitted Job Graph** (`jobgraphs/{job-id}`)

```json
{
  "jobId": "550e8400-e29b-41d4-a716-446655440000",
  "jobGraphPath": "s3://bucket/flink-ha/jobgraphs/550e8400-e29b-41d4-a716-446655440000",
  "submissionTime": 1704067200000,
  "data": "rO0ABXNyAEhvcmcuYXBhY2hlLmZsaW5rLnJ1bnRpbWUuc3RhdGUuUmV0cmlldmFibGVTdHJlYW1TdGF0ZUhhbmRsZQAAAAAAAAABAgABTAAQ..."
}
```

Note: The `data` field contains the serialized `RetrievableStateHandle<SubmittedJobGraph>`. The actual job graph binary is stored at the DFS path configured via `high-availability.storageDir`.

**3. Checkpoint Counter** (`jobs/{job-id}/checkpoints/checkpoint_id_counter`)

```json
{
  "counterValue": 42,
  "lastUpdated": 1704067200000,
  "jobId": "550e8400-e29b-41d4-a716-446655440000",
  "data": "rO0ABXNyAEFvcmcuYXBhY2hlLmZsaW5rLnJ1bnRpbWUuaGlnaGF2YWlsYWJpbGl0eS5zMy5TM0NoZWNrcG9pbnRJZENvdW50ZXIAAAAAAAAAAQIAAUoADGNvdW50ZXJWYWx1ZXhwAAAAAAAAACo="
}
```

Object Metadata:
- `ETag`: Critical for atomic get-and-increment operations

**4. Checkpoint Metadata** (`jobs/{job-id}/checkpoints/{checkpoint-id}`)

```json
{
  "checkpointId": 12345,
  "timestamp": 1704067200000,
  "checkpointPath": "s3://checkpoint-bucket/checkpoints/job-550e8400/checkpoint-12345",
  "stateSize": 104857600,
  "duration": 5234,
  "jobId": "550e8400-e29b-41d4-a716-446655440000",
  "checkpointType": "CHECKPOINT",
  "data": "rO0ABXNyAEhvcmcuYXBhY2hlLmZsaW5rLnJ1bnRpbWUuc3RhdGUuUmV0cmlldmFibGVTdHJlYW1TdGF0ZUhhbmRsZQAAAAAAAAABAgABTAAQ..."
}
```

The `data` field contains the serialized `RetrievableStateHandle<CompletedCheckpoint>` pointing to the actual checkpoint metadata in DFS.

### Example: Complete Structure for a Running Cluster

```
s3://my-flink-bucket/
└── flink-ha/
    └── k8s-s3-ha-app1/                    # Cluster ID
        ├── leader/
        │   ├── resource_manager           # Current RM leader
        │   ├── dispatcher                 # Current Dispatcher leader
        │   ├── rest_server                # Current REST server leader
        │   └── 550e8400-e29b-41d4-a716-446655440000 # Current JM leader for Job 1
        ├── jobgraphs/
        │   ├── 550e8400-e29b-41d4-a716-446655440000  # Job 1 graph ref
        │   └── 6ba7b810-9dad-11d1-80b4-00c04fd430c8  # Job 2 graph ref
        └── jobs/
            ├── 550e8400-e29b-41d4-a716-446655440000/
            │   └── checkpoints/
            │       ├── checkpoint_id_counter # Current counter: 42
            │       ├── 40                    # Checkpoint metadata
            │       ├── 41
            │       └── 42
            └── 6ba7b810-9dad-11d1-80b4-00c04fd430c8/
                └── checkpoints/
                    └── ...
```

## Appendix D: Test Plan

Unlike ZooKeeper, S3 does not have a dedicated `TestingServer` in the standard client libraries. Therefore, we will focus on mocking the S3 client dependency to test the service contract and ensure correct interaction with the S3 API.

For local integration testing, we will use **MinIO** or **LocalStack** to provide a real S3-compatible API.

### Unit and Integration Tests

- **Contract Testing**: Mock S3 client for testing HA service components to verify correct API usage and error handling
- **Concurrency**: Test leader election with multiple concurrent JobManagers competing for the same lease
- **Lease Logic**: Test lease expiration, renewal, and takeover scenarios
- **Atomicity**: Verify ETag-based conditional updates handle conflicts correctly
- **Consistency**: Verify strong read-after-write consistency for all metadata operations

### Repository Integration Test Execution Strategy

The repository keeps a strict package and naming split:

- **Unit tests**: `io.github.arunlakshman.flink.ha.s3` with `*Test` names
- **Integration tests**: `io.github.arunlakshman.flink.ha.s3.it` with `*IT` names

Integration tests use **Testcontainers MinIO** and are skipped automatically when Docker is unavailable.

Local run commands:

- Run unit tests only:
  `mvn -Dtest='*Test' test`
- Run integration tests only:
  `mvn -Dtest='*IT' test`
- Run integration tests with skip-guard (recommended for CI):
  `./scripts/run-minio-it.sh`
- Run a single integration class:
  `mvn -Dtest=S3CheckpointIdCounterMinioIT test`

CI strategy:

1. **Unit phase (fast gate)**: run `mvn -Dtest='*Test' test`
2. **Integration phase (container-enabled runner)**: run `./scripts/run-minio-it.sh`
3. Keep integration failures blocking for merge, since they validate real S3-compatible semantics (`If-None-Match`, `If-Match`, `412`) that mocks cannot fully prove.

### End-to-End Tests

Using **Minikube** with **MinIO** or **LocalStack**:

1. Start a Flink session/application cluster on K8s with S3 HA enabled
2. Kill one TaskManager pod or JobManager pod:
   `kubectl exec -it {pod_name} -- /bin/sh -c "kill 1"`
3. Wait for the job to recover from the latest checkpoint successfully

Real environment tests (AWS S3 or production MinIO):

- **Multiple JobManagers**: Run with multiple JobManagers and ensure leadership is correctly assigned and maintained
- **Active JM Failover**: Kill the active JobManager; the job should recover from the latest checkpoint via a standby leader
- **Job Lifecycle**: Cancel or fail the job; all HA data in S3 should be cleaned up
- **Cluster Restart**: Delete the JobManager deployment (simulating total cluster failure). The HA data in S3 should be retained. Upon starting the Flink cluster again, the job should recover from the metadata stored in S3

### Failure Scenarios

- **S3 Availability**: Test behavior during temporary S3 unavailability or network partitions
- **Rate Limiting**: Ensure the implementation handles S3 `429 Too Many Requests` or `503 Service Unavailable` errors with appropriate backoff
- **Data Integrity**: Test recovery when S3 objects are manually corrupted or have invalid JSON content
- **Clock Skew**: Test lease-based election robustness against clock skew between JobManager nodes

## Appendix E: Future Enhancements

- **S3 event notifications**: Use S3 event notifications (SQS/SNS) for real-time leader change detection instead of polling
- **Multi-region support**: Support cross-region replication for disaster recovery
- **S3 lifecycle policies**: Automatic cleanup of old HA metadata
- **Metrics**: Expose metrics for S3 operation latency, error rates, etc.
- **S3 Select**: Use S3 Select for efficient querying of HA metadata
