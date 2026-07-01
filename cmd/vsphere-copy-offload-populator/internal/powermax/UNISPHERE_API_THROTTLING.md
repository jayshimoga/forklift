# Unisphere API Throttling with Lease-Based Rate Limiting

## Overview

This document describes the Unisphere API throttling mechanism implemented to prevent overwhelming Dell PowerMax Unisphere REST API endpoints when multiple populator pods perform disk migrations concurrently.

## Problem Statement

During vSphere to OpenShift migrations using Storage XCOPY offload with PowerMax, each disk migration involves:

1. Creating PVC and VSphereXcopyVolumePopulator CR
2. Launching a populator pod that performs multiple Unisphere API calls:
   - Creating storage groups
   - Querying initiators and port groups
   - Creating masking views
   - Adding volumes to storage groups
   - Cleaning up resources after copy

When 100s of populator pods run concurrently, the high volume of API calls can overwhelm the Unisphere server, causing:
- API timeouts and 503 Service Unavailable errors
- Failed disk copies and migrations
- Degraded Unisphere performance

## Solution: Lease-Based API Throttling

### Architecture

The solution implements a distributed lease mechanism using Kubernetes Lease objects to throttle concurrent Unisphere API calls:

```
┌─────────────────────────────────────────────────────────────┐
│                    Kubernetes Cluster                        │
│                                                              │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │ Populator 1  │  │ Populator 2  │  │ Populator N  │     │
│  │              │  │              │  │              │     │
│  │ ┌──────────┐ │  │ ┌──────────┐ │  │ ┌──────────┐ │     │
│  │ │Unisphere │ │  │ │Unisphere │ │  │ │Unisphere │ │     │
│  │ │  Lease   │ │  │ │  Lease   │ │  │ │  Lease   │ │     │
│  │ │ Locker   │ │  │ │ Locker   │ │  │ │ Locker   │ │     │
│  │ └────┬─────┘ │  │ └────┬─────┘ │  │ └────┬─────┘ │     │
│  └──────┼───────┘  └──────┼───────┘  └──────┼───────┘     │
│         │                 │                 │              │
│         └─────────────────┼─────────────────┘              │
│                           │                                │
│                           ▼                                │
│         ┌─────────────────────────────────┐               │
│         │  Kubernetes Lease Objects       │               │
│         │  (per Symmetrix ID)              │               │
│         │                                  │               │
│         │  unisphere-api-<symID>-slot-0   │               │
│         │  unisphere-api-<symID>-slot-1   │               │
│         │  ...                             │               │
│         │  unisphere-api-<symID>-slot-N   │               │
│         └─────────────────────────────────┘               │
│                           │                                │
└───────────────────────────┼────────────────────────────────┘
                            │
                            ▼
                  ┌──────────────────┐
                  │  Dell PowerMax   │
                  │   Unisphere API  │
                  └──────────────────┘
```

### Key Components

#### 1. UnisphereLeaseLocker (`unisphere_lease.go`)

A dedicated component that manages distributed leases for Unisphere API access:

- **Lease Granularity**: Per-Unisphere instance (Symmetrix ID)
- **Concurrency Control**: Configurable number of concurrent API operation slots
- **Automatic Renewal**: Leases are automatically renewed while work is in progress
- **Graceful Degradation**: If lease renewal fails, the work is cancelled
- **Auto-Expiry**: Leases auto-expire after the lease duration (no explicit deletion needed)

#### 2. PowermaxClonner Integration

The `PowermaxClonner` struct now includes:
- `apiLeaseLocker *UnisphereLeaseLocker`: Optional lease locker instance
- `withAPILease()` helper method: Wraps API operations with lease acquisition

Critical API operations are wrapped with leases:
- `EnsureClonnerIgroup()`: Storage group creation, initiator queries, masking view creation
- `Map()`: Volume mapping to storage groups and masking views

### Configuration

The leasing mechanism is configured via environment variables:

| Environment Variable | Description | Default |
|---------------------|-------------|---------|
| `UNISPHERE_MAX_CONCURRENT_API_CALLS` | Maximum number of concurrent API operations per Unisphere instance | 10 |
| `UNISPHERE_LEASE_DURATION_SECONDS` | How long a lease is held (in seconds) | 60 |
| `UNISPHERE_LEASE_RETRY_INTERVAL_SECONDS` | How long to wait before retrying to acquire a held lease | 5 |
| `UNISPHERE_LEASE_NAMESPACE` | Kubernetes namespace for lease objects | `openshift-mtv` |

### Lease Lifecycle

1. **Lease Acquisition**:
   - Populator attempts to create a lease in one of the available slots (0 to N-1)
   - If all slots are taken, it waits and retries
   - If a lease is expired, it can be taken over

2. **Lease Renewal**:
   - Lease is automatically renewed every 15 seconds while work is in progress
   - If renewal fails, the work context is cancelled

3. **Lease Release**:
   - Lease auto-expires after 60 seconds (configurable)
   - No explicit deletion required (simplifies error handling)

### Behavior

#### With Lease Locker Enabled (Production)

When a Kubernetes clientset is provided to `NewPowermaxClonner()`:
- All critical Unisphere API operations acquire a lease before executing
- Maximum of N concurrent operations per Unisphere instance (configurable)
- Populator pods wait in queue if all lease slots are occupied
- Logged messages indicate lease acquisition and release

#### Without Lease Locker (Tests/Fallback)

When no clientset is provided (e.g., in unit tests):
- API operations execute directly without acquiring leases
- No throttling applied
- Logged message: "Unisphere API lease locker disabled (no clientset provided)"

## Tuning Recommendations

### Conservative (Default)
```bash
UNISPHERE_MAX_CONCURRENT_API_CALLS=10
UNISPHERE_LEASE_DURATION_SECONDS=60
```
- Suitable for most deployments
- Prevents overwhelming Unisphere
- May increase migration time for large-scale migrations

### Moderate
```bash
UNISPHERE_MAX_CONCURRENT_API_CALLS=20
UNISPHERE_LEASE_DURATION_SECONDS=45
```
- For larger deployments with robust Unisphere infrastructure
- Balances throughput and stability

### Aggressive
```bash
UNISPHERE_MAX_CONCURRENT_API_CALLS=30
UNISPHERE_LEASE_DURATION_SECONDS=30
```
- Only for high-capacity Unisphere deployments
- Monitor Unisphere performance closely
- Risk of API timeouts if Unisphere cannot handle the load

## Monitoring

### Log Messages

**Lease Initialization**:
```
Unisphere API lease locker initialized max_concurrent=10 lease_duration=1m0s
```

**Lease Acquisition**:
```
Unisphere API lease acquired slot=3 symmetrix=000123456789 max_concurrent=10
```

**Lease Waiting**:
```
all Unisphere API lease slots taken, waiting before retry slots=10 symmetrix=000123456789 wait=5s
```

**Lease Release**:
```
Unisphere API lease released slot=3 symmetrix=000123456789
```

**Lease Renewal Failure**:
```
failed to renew Unisphere API lease, work cancelled slot=3 symmetrix=000123456789
```

### Kubernetes Lease Objects

Monitor lease objects in the configured namespace:

```bash
kubectl get leases -n openshift-mtv | grep unisphere-api
```

Example output:
```
unisphere-api-000123456789-slot-0   populator-abc123   60s
unisphere-api-000123456789-slot-1   populator-def456   60s
unisphere-api-000123456789-slot-2   populator-ghi789   60s
```

### Metrics to Watch

1. **Migration Duration**: Track if migrations take longer with throttling enabled
2. **Unisphere API Errors**: Monitor for 503/500 errors from Unisphere
3. **Lease Wait Time**: Check logs for frequent "all slots taken" messages
4. **Lease Renewal Failures**: Watch for lease renewal failures indicating K8s API issues

## Comparison with Existing Host Lease Mechanism

The codebase already has a `HostLeaseLocker` for ESXi host operations. Here's how they differ:

| Aspect | HostLeaseLocker | UnisphereLeaseLocker |
|--------|----------------|---------------------|
| **Purpose** | Limit concurrent ESXi rescans | Throttle Unisphere API calls |
| **Granularity** | Per ESXi host | Per Unisphere instance (Symmetrix ID) |
| **Default Concurrency** | 2 | 10 |
| **Default Lease Duration** | 10 seconds | 60 seconds |
| **Scope** | Single operation (rescan) | Multiple API calls in a workflow |
| **Renewal Interval** | 3 seconds | 15 seconds |

Both use the same underlying Kubernetes Lease API mechanism but are tuned for different use cases.

## Troubleshooting

### Issue: Migrations are slower after enabling throttling

**Cause**: Concurrency limit is too restrictive

**Solution**: Increase `UNISPHERE_MAX_CONCURRENT_API_CALLS`:
```bash
UNISPHERE_MAX_CONCURRENT_API_CALLS=20
```

### Issue: Still seeing Unisphere 503 errors

**Cause**: Concurrency limit is still too high for the Unisphere capacity

**Solution**: Decrease `UNISPHERE_MAX_CONCURRENT_API_CALLS`:
```bash
UNISPHERE_MAX_CONCURRENT_API_CALLS=5
```

### Issue: Lease renewal failures

**Cause**: Kubernetes API server under load or network issues

**Solution**:
1. Check Kubernetes API server health
2. Increase lease duration to reduce renewal frequency:
```bash
UNISPHERE_LEASE_DURATION_SECONDS=90
```

### Issue: Populator pods stuck waiting for lease

**Cause**: Leaked leases from crashed pods

**Solution**: Leases auto-expire after the lease duration. Wait for expiry or manually delete:
```bash
kubectl delete lease -n openshift-mtv unisphere-api-<symID>-slot-<N>
```

## Future Enhancements

1. **Dynamic Concurrency Adjustment**: Automatically adjust concurrency based on Unisphere response times
2. **Per-Operation Granularity**: Different limits for read vs. write operations
3. **Metrics Export**: Export lease metrics to Prometheus for monitoring
4. **Priority Queuing**: Allow high-priority migrations to acquire leases faster
5. **Cross-Cluster Coordination**: Coordinate leases across multiple OpenShift clusters accessing the same Unisphere

## References

- Kubernetes Lease API: https://kubernetes.io/docs/concepts/architecture/leases/
- Dell PowerMax Unisphere REST API: https://developer.dell.com/apis/4477/versions/10.1.0.0/
- Forklift Migration Toolkit: https://github.com/kubev2v/forklift
