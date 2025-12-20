# FLIP-XXX: S3 High Availability for Flink

## Status

| Discussion thread | [TBD - mailing list thread] |
| ----------------- | --------------------------- |
| Vote thread       | [TBD - voting thread]       |
| JIRA              | [TBD - JIRA ticket]         |
| Release           | [TBD - target release]      |

Please keep the discussion on the mailing list rather than commenting on the wiki (wiki discussions get unwieldy fast).

## Motivation

- **Eliminate ZooKeeper dependency**: Remove the need for ZooKeeper cluster management, reducing operational overhead and infrastructure costs
- **Cloud-native approach**: Leverage S3-compatible object storage (AWS S3, MinIO, etc.) that is widely available in cloud and on-premise environments
- **Simplified deployment**: S3 is often already available in production environments, eliminating the need for additional infrastructure components
- **Cost efficiency**: S3 storage is typically more cost-effective than maintaining a dedicated ZooKeeper cluster
- **Scalability**: S3 provides virtually unlimited storage capacity for HA metadata
- **Multi-deployment support**: Works across all Flink deployment modes (standalone, YARN, Kubernetes, etc.)

## Background

### Current HA Architecture

Flink's High Availability service is implemented through the `HighAvailabilityServices` interface with five key components:

1. **LeaderElectionService**: Contends for leadership of JobManager components (ResourceManager, Dispatcher, JobManager, RestEndpoint)
2. **LeaderRetrievalService**: Retrieves active leader addresses for clients, TaskManagers, and JobManagers
3. **RunningJobsRegistry**: Tracks running jobs for recovery during failover
4. **SubmittedJobGraphStore**: Stores job graph metadata (location references to DFS)
5. **CheckpointRecoveryFactory**: Stores checkpoint metadata and counters

### S3 Capabilities

- **Atomic operations**: S3 supports conditional PUT operations using ETags for optimistic concurrency control
- **Object versioning**: S3 versioning can be used for additional safety (optional)
- **Eventual consistency**: S3 provides read-after-write consistency for new objects and eventual consistency for overwrites
- **Storage classes**: Support for different storage tiers (standard, infrequent access, etc.)
- **Lifecycle policies**: Automatic cleanup of old HA metadata

### S3 Limitations and Considerations

- **No native leader election**: S3 doesn't provide built-in leader election like ZooKeeper
- **Eventual consistency**: Must handle eventual consistency for leader election and metadata updates
- **Request rate limits**: Need to consider S3 request rate limits for frequent operations
- **Network latency**: S3 operations have higher latency than local ZooKeeper, requiring careful design

## Proposed Changes

### Architecture Overview

The S3 HA implementation will use:

- **S3 objects as key-value store**: Each HA component will use S3 object keys to store metadata
- **ETag-based atomic operations**: Use conditional PUTs with ETags for leader election and atomic updates
- **Lease-based leader election**: Implement a lease mechanism using S3 object timestamps and ETags
- **Periodic heartbeat updates**: Leaders periodically update their lease timestamp in S3

### Implementation Details

#### 1. S3HaServicesFactory

New factory class implementing `HaServicesFactory` interface:

- Location: `org.apache.flink.runtime.highavailability.S3HaServicesFactory`
- Configuration: `high-availability: org.apache.flink.runtime.highavailability.S3HaServicesFactory`
- Storage path: `high-availability.storageDir: s3://bucket-name/flink-ha`

#### 2. S3LeaderElectionService

**Leader Election Algorithm**:

1. Multiple JobManagers attempt to create/update a leader object in S3
2. Use conditional PUT with ETag for atomic compare-and-swap semantics
3. Leader object contains:
   - Leader address (host:port)
   - Lease timestamp
   - Lease duration
   - Leader component identifier
4. Leader periodically renews lease by updating the object with new timestamp
5. Followers check lease validity; if expired, attempt to take over leadership

**S3 Object Structure**:

```
s3://bucket/flink-ha/{cluster-id}/leader/{component-name}
Content: JSON with leader address, lease timestamp, lease duration
```

### S3 Folder Structure and Layout

The following diagrams illustrate the complete S3 bucket structure and the layout of each file type:

#### Overall S3 Bucket Structure

```
s3://bucket-name/
└── flink-ha/                          # Root HA directory (from high-availability.storageDir)
    └── {cluster-id}/                  # Cluster identifier (e.g., "standalone-k8s-s3-ha-app1")
        ├── leader/                    # Leader election objects
        │   ├── resourcemanager       # ResourceManager leader
        │   ├── dispatcher            # Dispatcher leader
        │   ├── jobmanager            # JobManager leader
        │   └── restendpoint          # RestEndpoint leader
        ├── running-jobs/              # Running jobs registry
        │   ├── {job-id-1}            # Job ID (UUID format)
        │   ├── {job-id-2}
        │   └── ...
        ├── jobgraphs/                 # Submitted job graphs (location references)
        │   ├── {job-id-1}            # Job ID (UUID format)
        │   ├── {job-id-2}
        │   └── ...
        ├── checkpoint-counter         # Atomic checkpoint counter (single file)
        └── checkpoints/               # Checkpoint metadata
            ├── {checkpoint-id-1}      # Checkpoint ID (long integer)
            ├── {checkpoint-id-2}
            └── ...
```

#### File Layouts

**1. Leader Election Object** (`s3://bucket/flink-ha/{cluster-id}/leader/{component-name}`)

```
Object Path Examples:
  - s3://bucket/flink-ha/my-cluster/leader/resourcemanager
  - s3://bucket/flink-ha/my-cluster/leader/dispatcher
  - s3://bucket/flink-ha/my-cluster/leader/jobmanager
  - s3://bucket/flink-ha/my-cluster/leader/restendpoint

File Content (JSON):
┌─────────────────────────────────────────────────────────────┐
│ {                                                           │
│   "leaderAddress": "jobmanager1.example.com:6123",         │
│   "leaseTimestamp": 1704067200000,                          │
│   "leaseDuration": 15000,                                   │
│   "component": "jobmanager",                                │
│   "clusterId": "my-cluster"                                 │
│ }                                                           │
└─────────────────────────────────────────────────────────────┘

Object Metadata:
  - ETag: Used for conditional PUT operations (atomic compare-and-swap)
  - LastModified: Timestamp of last update (used for lease validation)
```

**2. Running Jobs Registry** (`s3://bucket/flink-ha/{cluster-id}/running-jobs/{job-id}`)

```
Object Path Example:
  s3://bucket/flink-ha/my-cluster/running-jobs/550e8400-e29b-41d4-a716-446655440000

File Content (JSON):
┌─────────────────────────────────────────────────────────────┐
│ {                                                           │
│   "jobId": "550e8400-e29b-41d4-a716-446655440000",         │
│   "jobName": "Stateful Processing Job",                     │
│   "submissionTime": 1704067200000,                          │
│   "status": "RUNNING",                                      │
│   "jobManagerAddress": "jobmanager1.example.com:6123"      │
│ }                                                           │
└─────────────────────────────────────────────────────────────┘

Object Metadata:
  - ETag: Used for atomic PUT/DELETE operations
  - LastModified: Job registration timestamp
```

**3. Submitted Job Graph** (`s3://bucket/flink-ha/{cluster-id}/jobgraphs/{job-id}`)

```
Object Path Example:
  s3://bucket/flink-ha/my-cluster/jobgraphs/550e8400-e29b-41d4-a716-446655440000

File Content (JSON):
┌─────────────────────────────────────────────────────────────┐
│ {                                                           │
│   "jobId": "550e8400-e29b-41d4-a716-446655440000",         │
│   "jobGraphPath": "hdfs://namenode:9000/flink/jobgraphs/   │
│                    550e8400-e29b-41d4-a716-446655440000",   │
│   "storageType": "HDFS",                                    │
│   "submissionTime": 1704067200000                           │
│ }                                                           │
└─────────────────────────────────────────────────────────────┘

Note: This object stores a reference to the actual job graph,
      which is stored in DFS (HDFS, S3, etc.) configured via
      high-availability.storageDir

Object Metadata:
  - ETag: Used for atomic updates
  - LastModified: Job graph submission timestamp
```

**4. Checkpoint Counter** (`s3://bucket/flink-ha/{cluster-id}/checkpoint-counter`)

```
Object Path Example:
  s3://bucket/flink-ha/my-cluster/checkpoint-counter

File Content (JSON):
┌─────────────────────────────────────────────────────────────┐
│ {                                                           │
│   "counterValue": 42,                                       │
│   "lastUpdated": 1704067200000,                             │
│   "clusterId": "my-cluster"                                 │
│ }                                                           │
└─────────────────────────────────────────────────────────────┘

Object Metadata:
  - ETag: Critical for atomic get-and-increment operations
          (conditional PUT based on current ETag value)
  - LastModified: Last counter increment timestamp
```

**5. Checkpoint Metadata** (`s3://bucket/flink-ha/{cluster-id}/checkpoints/{checkpoint-id}`)

```
Object Path Example:
  s3://bucket/flink-ha/my-cluster/checkpoints/12345

File Content (JSON):
┌─────────────────────────────────────────────────────────────┐
│ {                                                           │
│   "checkpointId": 12345,                                    │
│   "timestamp": 1704067200000,                               │
│   "checkpointPath": "s3://checkpoint-bucket/checkpoints/    │
│                      job-550e8400/checkpoint-12345",        │
│   "stateSize": 104857600,                                   │
│   "duration": 5234,                                         │
│   "jobId": "550e8400-e29b-41d4-a716-446655440000",         │
│   "checkpointType": "CHECKPOINT",                           │
│   "externalPath": "s3://checkpoint-bucket/external/...",   │
│   "props": {                                                │
│     "checkpointType": "FULL",                               │
│     "formatType": "NATIVE"                                  │
│   }                                                         │
│ }                                                           │
└─────────────────────────────────────────────────────────────┘

Object Metadata:
  - ETag: Used for atomic updates
  - LastModified: Checkpoint completion timestamp
```

#### Example: Complete Structure for a Running Cluster

```
s3://my-flink-bucket/
└── flink-ha/
    └── k8s-s3-ha-app1/                    # Cluster ID
        ├── leader/
        │   ├── resourcemanager            # Current RM leader
        │   ├── dispatcher                 # Current Dispatcher leader
        │   ├── jobmanager                 # Current JM leader
        │   └── restendpoint               # Current REST endpoint leader
        ├── running-jobs/
        │   ├── 550e8400-e29b-41d4-a716-446655440000  # Job 1
        │   └── 6ba7b810-9dad-11d1-80b4-00c04fd430c8  # Job 2
        ├── jobgraphs/
        │   ├── 550e8400-e29b-41d4-a716-446655440000  # Job 1 graph ref
        │   └── 6ba7b810-9dad-11d1-80b4-00c04fd430c8  # Job 2 graph ref
        ├── checkpoint-counter             # Current counter: 42
        └── checkpoints/
            ├── 40                         # Checkpoint metadata
            ├── 41
            ├── 42
            └── ...
```

#### 3. S3LeaderRetrievalService

- Polls S3 leader object for active leader address
- Uses S3 object metadata (LastModified) to detect leader changes
- Implements exponential backoff for polling to reduce S3 API calls
- Falls back to cached address if S3 is temporarily unavailable

#### 4. S3RunningJobsRegistry

- Stores running job IDs as S3 objects
- Object key: `s3://bucket/flink-ha/{cluster-id}/running-jobs/{job-id}`
- Content: Job metadata (job name, submission time, etc.)
- Atomic add/remove using conditional PUT/DELETE

#### 5. S3SubmittedJobGraphStore

- Stores job graph location references in S3
- Object key: `s3://bucket/flink-ha/{cluster-id}/jobgraphs/{job-id}`
- Content: JSON with DFS path to actual job graph
- Actual job graph data stored in DFS (configured via `high-availability.storageDir`)

#### 6. S3CheckpointRecoveryFactory

**Checkpoint Counter**:

- Uses S3 object with ETag for atomic increment operations
- Object key: `s3://bucket/flink-ha/{cluster-id}/checkpoint-counter`
- Implements get-and-increment using conditional PUT

**Completed Checkpoints**:

- Stores checkpoint metadata in S3
- Object key: `s3://bucket/flink-ha/{cluster-id}/checkpoints/{checkpoint-id}`
- Content: Checkpoint metadata (location, timestamp, state size, etc.)

### S3 Client Configuration

- Support for AWS S3 and S3-compatible storage (MinIO, etc.)
- Configurable endpoint, credentials, region
- Support for IAM roles, access keys, and session tokens
- Configurable retry policies and timeouts
- Support for S3 path-style and virtual-hosted-style URLs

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
s3.ha.path-style: false                   # Use virtual-hosted-style URLs

# Leader election settings
s3.ha.leader.lease-duration: 15000        # Lease duration in milliseconds
s3.ha.leader.renew-interval: 5000         # Lease renewal interval in milliseconds
s3.ha.leader.retry-interval: 1000         # Retry interval for leader election

# Polling settings
s3.ha.retrieval.poll-interval: 2000       # Polling interval for leader retrieval
s3.ha.retrieval.max-backoff: 30000        # Maximum backoff for polling
```

## How to Use

### Standalone Cluster

**flink-conf.yaml**:

```yaml
high-availability: org.apache.flink.runtime.highavailability.S3HaServicesFactory
high-availability.storageDir: s3://my-flink-bucket/flink-ha
s3.ha.region: us-west-2
restart-strategy: fixed-delay
restart-strategy.fixed-delay.attempts: 10
```

### YARN Deployment

Same configuration as standalone, with YARN-specific settings:

```bash
./bin/flink run -m yarn-cluster \
  -Dhigh-availability=org.apache.flink.runtime.highavailability.S3HaServicesFactory \
  -Dhigh-availability.storageDir=s3://my-flink-bucket/flink-ha \
  -Drestart-strategy=fixed-delay \
  -Drestart-strategy.fixed-delay.attempts=10 \
  ./examples/streaming/StateMachineExample.jar
```

### Kubernetes Deployment

**Native Kubernetes**:

```bash
./bin/flink run-application -t kubernetes-application \
  -Dkubernetes.cluster-id=k8s-s3-ha-app1 \
  -Dhigh-availability=org.apache.flink.runtime.highavailability.S3HaServicesFactory \
  -Dhigh-availability.storageDir=s3://my-flink-bucket/flink-ha \
  -Drestart-strategy=fixed-delay \
  -Drestart-strategy.fixed-delay.attempts=10 \
  local:///opt/flink/examples/streaming/StateMachineExample.jar
```

**Standalone on Kubernetes**:

Add to `flink-configuration-configmap.yaml`:

```yaml
data:
  flink-conf.yaml: |+
    kubernetes.cluster-id: standalone-k8s-s3-ha-app1
    high-availability: org.apache.flink.runtime.highavailability.S3HaServicesFactory
    high-availability.storageDir: s3://my-flink-bucket/flink-ha
    restart-strategy: fixed-delay
    restart-strategy.fixed-delay.attempts: 10
```

## Compatibility, Deprecation, and Migration Plan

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

## Test Plan

Unlike ZooKeeper, S3 does not have a dedicated `TestingServer` in the standard client libraries. Therefore, we will focus on mocking the S3 client dependency to test the service contract and ensure correct interaction with the S3 API.

For local integration testing, we will use **MinIO** or **LocalStack** to provide a real S3-compatible API.

### Unit & Integration Tests

- **Contract Testing**: Mock S3 client for testing HA service components to verify correct API usage and error handling.
- **Concurrency**: Test leader election with multiple concurrent JobManagers competing for the same lease.
- **Lease Logic**: Test lease expiration, renewal, and takeover scenarios.
- **Atomicity**: Verify ETag-based conditional updates handle conflicts correctly.
- **Consistency**: Test behavior under eventual consistency models (ensuring robustness even though S3 now provides strong read-after-write consistency).

### End-to-End Tests

Fortunately, we can use **Minikube** along with **MinIO** or **LocalStack** for E2E tests. The process involves:
1. Start a Flink session/application cluster on K8s with S3 HA enabled.
2. Kill one TaskManager pod or JobManager pod:
   `kubectl exec -it {pod_name} -- /bin/sh -c "kill 1"`
3. Wait for the job to recover from the latest checkpoint successfully.

Moreover, we need to test the new `S3HaService` in real environments (e.g., AWS S3 or a production-grade MinIO cluster) with the following scenarios:

- **Multiple JobManagers**: Run with multiple JobManagers and ensure leadership is correctly assigned and maintained.
- **Active JM Failover**: Kill the active JobManager; the job should recover from the latest checkpoint via a standby leader.
- **Job Lifecycle**: Cancel or fail the job; all HA data in S3 should be cleaned up.
- **Cluster Restart**: Delete the JobManager deployment (simulating a total cluster failure). The HA data in S3 should be retained. Upon starting the Flink cluster again, the job should recover from the metadata stored in S3.

### Failure Scenarios

- **S3 Availability**: Test behavior during temporary S3 unavailability or network partitions.
- **Rate Limiting**: Ensure the implementation handles S3 `429 Too Many Requests` or `503 Service Unavailable` errors with appropriate backoff.
- **Data Integrity**: Test recovery when S3 objects are manually corrupted or have invalid JSON content.
- **Clock Skew**: Test lease-based election robustness against clock skew between JobManager nodes.


## Rejected Alternatives

### S3 with DynamoDB Conditional Updates

**Rejected because**:

- AWS-specific solution, not portable
- Adds another service dependency
- Increases operational complexity
- S3 ETags provide sufficient atomicity for our use case

## S3 Client Implementation

### S3 Client Library

- Use AWS SDK for Java (v2) for S3 operations
- Support for both AWS S3 and S3-compatible storage via endpoint configuration
- Implement custom retry logic for transient failures
- Connection pooling and request batching where possible

### Error Handling

- **Transient failures**: Retry with exponential backoff
- **Permanent failures**: Fail fast with clear error messages
- **Consistency issues**: Implement reconciliation logic for eventual consistency
- **Rate limiting**: Implement backoff and request throttling

### Performance Optimizations

- **Caching**: Cache leader addresses and metadata locally
- **Batching**: Batch multiple S3 operations where possible
- **Reduced polling**: Use longer polling intervals with event-driven updates where feasible
- **Connection reuse**: Reuse S3 client connections across operations

## Security Considerations

- **Credentials**: Support IAM roles, access keys, and session tokens
- **Encryption**: Support S3 server-side encryption (SSE-S3, SSE-KMS)
- **Access control**: Use IAM policies to restrict access to HA bucket
- **Network security**: Support VPC endpoints for private S3 access
- **Audit logging**: Log all S3 operations for security auditing

## Future Enhancements

- **S3 event notifications**: Use S3 event notifications (SQS/SNS) for real-time leader change detection instead of polling
- **Multi-region support**: Support cross-region replication for disaster recovery
- **S3 lifecycle policies**: Automatic cleanup of old HA metadata
- **Metrics**: Expose metrics for S3 operation latency, error rates, etc.
- **S3 Select**: Use S3 Select for efficient querying of HA metadata

## References

- [FLIP-144: Native Kubernetes HA for Flink](https://cwiki.apache.org/confluence/display/FLINK/FLIP-144%3A+Native+Kubernetes+HA+for+Flink)
- [AWS S3 Conditional PUT Documentation](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html)
- [Flink High Availability Services](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/checkpoints/#high-availability)
