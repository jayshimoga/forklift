package powermax

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	coordinationclientv1 "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/klog/v2"
)

// UnisphereLeaseLocker is a mechanism to use k8s lease objects to throttle
// concurrent Unisphere API calls. This prevents overwhelming the Unisphere
// REST API when multiple populator pods are performing disk migrations.
type UnisphereLeaseLocker struct {
	// namespace for the lease objects
	namespace string
	clientset kubernetes.Interface
	// leaseDuration is how long the lease is held (in seconds). Default: 60 seconds
	// Can be configured via UNISPHERE_LEASE_DURATION_SECONDS env var
	leaseDuration time.Duration
	// retryInterval is how long to wait before retrying to acquire a held lease. Default: 5 seconds
	retryInterval time.Duration
	// renewInterval is how often to renew the lease while work is running. Default: 15 seconds
	renewInterval time.Duration
	// maxConcurrentHolders is the maximum number of concurrent lease holders per Unisphere instance. Default: 10
	// Can be configured via UNISPHERE_MAX_CONCURRENT_API_CALLS env var
	maxConcurrentHolders int
}

// NewUnisphereLeaseLocker creates a new UnisphereLeaseLocker with the given clientset
func NewUnisphereLeaseLocker(clientset kubernetes.Interface) *UnisphereLeaseLocker {
	h := UnisphereLeaseLocker{
		clientset:            clientset,
		leaseDuration:        60 * time.Second,
		retryInterval:        5 * time.Second,
		renewInterval:        15 * time.Second,
		maxConcurrentHolders: 10,
		namespace:            "openshift-mtv",
	}

	if leaseNs := os.Getenv("UNISPHERE_LEASE_NAMESPACE"); leaseNs != "" {
		h.namespace = leaseNs
	}

	if durationStr := os.Getenv("UNISPHERE_LEASE_DURATION_SECONDS"); durationStr != "" {
		if duration, err := time.ParseDuration(durationStr + "s"); err == nil {
			h.leaseDuration = duration
		}
	}

	if maxConcurrentStr := os.Getenv("UNISPHERE_MAX_CONCURRENT_API_CALLS"); maxConcurrentStr != "" {
		if maxConcurrent, err := strconv.Atoi(maxConcurrentStr); err == nil && maxConcurrent > 0 {
			h.maxConcurrentHolders = maxConcurrent
		}
	}

	if retryIntervalStr := os.Getenv("UNISPHERE_LEASE_RETRY_INTERVAL_SECONDS"); retryIntervalStr != "" {
		if interval, err := time.ParseDuration(retryIntervalStr + "s"); err == nil {
			h.retryInterval = interval
		}
	}

	return &h
}

// WithAPILease acquires a distributed lease for a specific Unisphere instance (symmetrix ID).
// It blocks until the lease is acquired or the context is canceled.
// The actual work (API calls) is performed by the provided `work` function.
// The lease is automatically renewed while work is running and deleted when complete.
func (h *UnisphereLeaseLocker) WithAPILease(ctx context.Context, symmetrixID string, work func(ctx context.Context) error) error {
	if symmetrixID == "" {
		return fmt.Errorf("symmetrixID is empty, can't hold a lease without any identity")
	}

	// Sanitize symmetrixID for use in lease name (must be valid DNS label)
	leaseName := fmt.Sprintf("unisphere-api-%s", symmetrixID)
	if dnsValidationErrors := validation.IsDNS1123Label(leaseName); len(dnsValidationErrors) > 0 {
		return fmt.Errorf("the symmetrixID to use for the lease isn't a valid DNS name: %v", dnsValidationErrors)
	}

	// 1. Define a unique identity for this populator instance (the lock holder).
	lockHolderIdentity, err := os.Hostname()
	if err != nil {
		lockHolderIdentity = "populator-" + uuid.New().String()
	}
	log := klog.Background().WithName("powermax").WithName("unisphere-lease")
	log.V(2).Info("populator identity", "identity", lockHolderIdentity, "symmetrix", symmetrixID)

	// 2. Get the lease client
	leaseClient := h.clientset.CoordinationV1().Leases(h.namespace)

	// 3. Pre-check: Verify we can access the Lease API before entering retry loop.
	// Try to get slot-0 as a test (it may or may not exist)
	testLeaseName := fmt.Sprintf("%s-slot-0", leaseName)
	_, err = leaseClient.Get(ctx, testLeaseName, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		// API access error (not just "lease doesn't exist") - fail fast
		return fmt.Errorf("failed to access lease API for Unisphere %s (failing fast - not retrying): %w", symmetrixID, err)
	}

	// 4. Try to acquire any available lease slot in a retry loop
	leaseDurationSec := int32(h.leaseDuration.Seconds())

	for {
		// Check if context is canceled
		if ctx.Err() != nil {
			return fmt.Errorf("context canceled while waiting for Unisphere API lease: %w", ctx.Err())
		}

		// Try each slot in order
		for slot := 0; slot < h.maxConcurrentHolders; slot++ {
			slotLeaseName := fmt.Sprintf("%s-slot-%d", leaseName, slot)

			// Try to create the lease for this slot
			now := metav1.NewMicroTime(time.Now())
			lease := &coordinationv1.Lease{
				ObjectMeta: metav1.ObjectMeta{
					Name:      slotLeaseName,
					Namespace: h.namespace,
				},
				Spec: coordinationv1.LeaseSpec{
					HolderIdentity:       &lockHolderIdentity,
					LeaseDurationSeconds: &leaseDurationSec,
					AcquireTime:          &now,
					RenewTime:            &now,
				},
			}

			createdLease, err := leaseClient.Create(ctx, lease, metav1.CreateOptions{})
			if err == nil {
				// Successfully created the lease - we have a slot!
				log.Info("Unisphere API lease acquired", "slot", slot, "symmetrix", symmetrixID, "max_concurrent", h.maxConcurrentHolders)
				return h.executeWorkWithLease(ctx, leaseClient, createdLease, symmetrixID, slot, work)
			}

			// If it's not an "already exists" error, it's an API error - fail fast
			if !apierrors.IsAlreadyExists(err) {
				return fmt.Errorf("failed to create Unisphere API lease for symmetrix %s slot %d (API error - not retrying): %w", symmetrixID, slot, err)
			}

			// Lease already exists - check if it's expired or still held
			existingLease, getErr := leaseClient.Get(ctx, slotLeaseName, metav1.GetOptions{})
			if getErr != nil {
				if !apierrors.IsNotFound(getErr) {
					// Failed to get the existing lease - this is an API error
					return fmt.Errorf("failed to get existing Unisphere API lease for symmetrix %s slot %d (API error - not retrying): %w", symmetrixID, slot, getErr)
				}
				// Lease was deleted between create and get - try this slot again
				log.V(2).Info("lease was deleted, retrying slot", "lease", slotLeaseName)
				// Retry this slot immediately by continuing the loop
				slot--
				continue
			}

			// Check if the lease is expired
			if h.isLeaseExpired(existingLease) {
				// Lease is expired - try to take it over
				log.Info("Unisphere API lease expired, attempting takeover", "lease", slotLeaseName, "slot", slot)
				existingLease.Spec.HolderIdentity = &lockHolderIdentity
				now := metav1.NewMicroTime(time.Now())
				existingLease.Spec.AcquireTime = &now
				existingLease.Spec.RenewTime = &now

				updatedLease, updateErr := leaseClient.Update(ctx, existingLease, metav1.UpdateOptions{})
				if updateErr == nil {
					// Successfully took over the expired lease
					log.Info("Unisphere API lease acquired (expired takeover)", "slot", slot, "symmetrix", symmetrixID)
					return h.executeWorkWithLease(ctx, leaseClient, updatedLease, symmetrixID, slot, work)
				}
				// Update failed (likely someone else took it or conflict) - try next slot
				log.V(2).Info("failed to take over expired Unisphere API lease", "slot", slot, "err", updateErr)
			} else {
				// Lease is held by someone else
				holder := "unknown"
				if existingLease.Spec.HolderIdentity != nil {
					holder = *existingLease.Spec.HolderIdentity
				}
				log.V(2).Info("Unisphere API lease slot held by another", "slot", slot, "symmetrix", symmetrixID, "holder", holder)
			}
		}

		// All slots are taken - wait and retry
		log.Info("all Unisphere API lease slots taken, waiting before retry", "slots", h.maxConcurrentHolders, "symmetrix", symmetrixID, "wait", h.retryInterval)

		select {
		case <-time.After(h.retryInterval):
			// Retry all slots
		case <-ctx.Done():
			return fmt.Errorf("context canceled while waiting for Unisphere API lease: %w", ctx.Err())
		}
	}
}

// isLeaseExpired checks if a lease has expired
func (h *UnisphereLeaseLocker) isLeaseExpired(lease *coordinationv1.Lease) bool {
	if lease.Spec.RenewTime == nil || lease.Spec.LeaseDurationSeconds == nil {
		return false
	}
	expiryTime := lease.Spec.RenewTime.Add(time.Duration(*lease.Spec.LeaseDurationSeconds) * time.Second)
	return time.Now().After(expiryTime)
}

// executeWorkWithLease executes the work while holding the lease and renewing it periodically
func (h *UnisphereLeaseLocker) executeWorkWithLease(
	ctx context.Context,
	leaseClient coordinationclientv1.LeaseInterface,
	lease *coordinationv1.Lease,
	symmetrixID string,
	slot int,
	work func(context.Context) error,
) error {
	log := klog.Background().WithName("powermax").WithName("unisphere-lease")
	log.Info("Unisphere API lease acquired", "slot", slot, "symmetrix", symmetrixID)

	// Create a context for the work that we can cancel if renewal fails
	workCtx, workCancel := context.WithCancel(ctx)
	defer workCancel()

	// Create a context for the renewal goroutine
	renewCtx, renewCancel := context.WithCancel(ctx)
	defer renewCancel()

	// Channel to signal work completion
	workDone := make(chan struct{})
	renewalErrors := make(chan error, 1)

	// Start lease renewal goroutine
	go func() {
		ticker := time.NewTicker(h.renewInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				// Renew the lease
				now := metav1.NewMicroTime(time.Now())
				lease.Spec.RenewTime = &now

				updatedLease, err := leaseClient.Update(renewCtx, lease, metav1.UpdateOptions{})
				if err != nil {
					log.Error(err, "failed to renew Unisphere API lease", "slot", slot, "symmetrix", symmetrixID)

					// Cancel the work context immediately - we've lost the lock!
					workCancel()

					select {
					case renewalErrors <- fmt.Errorf("failed to renew Unisphere API lease, work cancelled: %w", err):
					default:
					}
					return
				}
				lease = updatedLease
				log.V(2).Info("Unisphere API lease renewed", "slot", slot, "symmetrix", symmetrixID)

			case <-renewCtx.Done():
				// Work completed or context canceled
				return
			case <-workDone:
				// Work completed
				return
			}
		}
	}()

	// Execute the work
	workErr := work(workCtx)
	close(workDone)
	renewCancel() // Stop the renewal goroutine

	// Check if there was a renewal error
	select {
	case renewErr := <-renewalErrors:
		if workErr == nil {
			workErr = renewErr
		}
		// Add context to help debugging
		if errors.Is(workCtx.Err(), context.Canceled) {
			log.Info("work cancelled due to Unisphere API lease renewal failure", "slot", slot, "symmetrix", symmetrixID)
		}
	default:
	}

	log.Info("Unisphere API lease released", "slot", slot, "symmetrix", symmetrixID)

	// Note: We intentionally do NOT delete the lease explicitly.
	// The lease will auto-expire after leaseDuration (60s), at which point
	// other pods can acquire it. This is simpler and more reliable than
	// explicit deletion, which can fail silently. The 60-second delay is
	// acceptable given typical Unisphere API operation durations.
	log.V(2).Info("Unisphere API lease will auto-expire", "slot", slot, "symmetrix", symmetrixID, "duration", h.leaseDuration)

	return workErr
}
