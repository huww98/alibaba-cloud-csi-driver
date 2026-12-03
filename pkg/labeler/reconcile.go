/*
Copyright 2025 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package labeler

import (
	"context"
	"errors"
	"fmt"

	"github.com/kubernetes-sigs/alibaba-cloud-csi-driver/pkg/cloud"
	"github.com/kubernetes-sigs/alibaba-cloud-csi-driver/pkg/cloud/metadata"
	"github.com/kubernetes-sigs/alibaba-cloud-csi-driver/pkg/disk"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
)

// Reconciler holds the labeler's shared state for processing nodes.
type Reconciler struct {
	Client     kubernetes.Interface
	ECS        cloud.ECSv2Interface
	EFLO       cloud.EFLOInterface
	RegionID   string
	NodeLister corev1listers.NodeLister
	Queue      workqueue.TypedRateLimitingInterface[string]
	Resolver   *disk.NodeInfoResolver
}

func (r *Reconciler) enqueue(obj any) {
	node, ok := obj.(*v1.Node)
	if !ok {
		return
	}
	if node.Name == "" {
		return
	}
	r.Queue.Add(node.Name)
}

func (r *Reconciler) runWorker(ctx context.Context) {
	for r.processNextItem(ctx) {
	}
}

func (r *Reconciler) processNextItem(ctx context.Context) bool {
	key, shutdown := r.Queue.Get()
	if shutdown {
		return false
	}
	defer r.Queue.Done(key)

	logger := klog.FromContext(ctx)
	err := r.reconcile(ctx, logger, key)
	if err == nil {
		r.Queue.Forget(key)
		return true
	}
	logger.Error(err, "reconcile failed", "node", key)
	r.Queue.AddRateLimited(key)
	return true
}

// reconcile handles a single Node.
// Skip conditions (in order):
//  1. Node already has disk.MaxDiskAnnotation. This avoids a thundering herd of
//     OpenAPI calls when labeler restarts / leader changes. Admins who need
//     recomputation can delete the annotation.
//  2. ProviderID / labels do not yield an instance id.
func (r *Reconciler) reconcile(ctx context.Context, logger klog.Logger, nodeName string) error {
	node, err := r.NodeLister.Get(nodeName)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}

	logger = logger.WithValues("node", nodeName)
	ctx = klog.NewContext(ctx, logger)

	if _, ok := node.Annotations[disk.MaxDiskAnnotation]; ok {
		logger.V(5).Info("skip node with existing annotation")
		return nil
	}

	m := metadata.NewEmptyMetadata()
	m.AddKubernetesNode(node)
	m.EnableEFLO(r.EFLO)
	m.EnableOpenAPI(r.ECS)
	mp := m.WithSession(ctx)

	instanceID, err := mp.Get(metadata.InstanceID)
	if err != nil {
		if errors.Is(err, metadata.ErrUnknownMetadataKey) { // Edge node?
			logger.V(4).Info("skip node without instance id", "providerID", node.Spec.ProviderID, "err", err)
			return nil
		}
		return err
	}

	machineKind, mkErr := m.MachineKind()
	if mkErr != nil && !errors.Is(mkErr, metadata.ErrUnknownMetadataKey) {
		return fmt.Errorf("determine machine kind for %s: %w", nodeName, mkErr)
	}
	switch machineKind {
	case metadata.MachineKindECS, metadata.MachineKindLingjun:
	default:
		logger.V(3).Info("skip unknown machine kind", "kind", machineKind)
		return nil
	}

	info, err := r.Resolver.Resolve(ctx, mp)
	if err != nil {
		return fmt.Errorf("resolve node info of %s: %w", instanceID, err)
	}
	diskQuantity, diskTypes := info.Quantity, info.DiskTypes

	attachedDisks, err := disk.GetAttachedCloudDisks(ctx, r.ECS, instanceID, r.RegionID)
	if err != nil {
		return fmt.Errorf("describe disks for %s: %w", instanceID, err)
	}

	managed := disk.CollectManagedVolumes(node)
	var nonManaged int32 = 0
	for _, d := range attachedDisks {
		if !managed.Has(d) {
			nonManaged++
		}
	}
	maxVolumes := diskQuantity - nonManaged

	patch := disk.BuildNodePatch(node, int(maxVolumes), diskTypes, disk.MaxDiskAnnotation)
	if patch == nil {
		logger.V(5).Info("node already up to date")
		return nil
	}
	_, err = r.Client.CoreV1().Nodes().Patch(ctx, nodeName, types.StrategicMergePatchType, patch, metav1.PatchOptions{})
	if err != nil {
		return fmt.Errorf("patch node: %w", err)
	}
	logger.V(2).Info("patched node",
		"maxVolumes", maxVolumes,
		"diskQuantity", diskQuantity,
		"diskTypes", diskTypes,
	)
	return nil
}
