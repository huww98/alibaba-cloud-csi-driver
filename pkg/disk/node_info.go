/*
Copyright 2025 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package disk

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/kubernetes-sigs/alibaba-cloud-csi-driver/pkg/cloud"
	"github.com/kubernetes-sigs/alibaba-cloud-csi-driver/pkg/cloud/metadata"
	"github.com/kubernetes-sigs/alibaba-cloud-csi-driver/pkg/common"
	"github.com/kubernetes-sigs/alibaba-cloud-csi-driver/pkg/utils/ttlcache"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
)

// nodeInfoCacheTTL is how long the data of an instance type is cached. Instance
// types are immutable, the TTL only bounds the effect of a failed or outdated
// OpenAPI response.
const nodeInfoCacheTTL = 24 * time.Hour

// NodeInfo describes the node behind an instance: the facts its topology and its
// volume limit are derived from.
type NodeInfo struct {
	ZoneID string
	// Quantity is 0 when it was not resolved, see GetNodeInfo.
	Quantity int32
	// DiskTypes are the disk categories the node supports, empty if unknown.
	DiskTypes []string
	Lingjun   bool
	HpnZone   string
}

type diskQuantities struct {
	normal      int32
	highDensity int32
}

type diskTypeCacheKey struct {
	instanceType string
	zoneID       string
}

// NodeInfoResolver resolves the node info of an arbitrary instance. It is shared
// by the ControllerGetNodeInfo flow and the labeler: the caller initializes a
// metadata provider with what it knows (an instance ID, or a Node object) and
// gets the same answer.
type NodeInfoResolver struct {
	ecs      cloud.ECSv2Interface
	eflo     cloud.EFLOInterface // nil if the driver is not configured for Lingjun
	regionID string
	// Most clusters only use a handful of instance types, node types and zones.
	instanceTypeCache *ttlcache.TTLCache[string, diskQuantities]
	nodeTypeCache     *ttlcache.TTLCache[string, int32]
	diskTypesCache    *ttlcache.TTLCache[diskTypeCacheKey, []string]
}

func NewNodeInfoResolver(ecs cloud.ECSv2Interface, eflo cloud.EFLOInterface, regionID string) *NodeInfoResolver {
	return &NodeInfoResolver{
		ecs:               ecs,
		eflo:              eflo,
		regionID:          regionID,
		instanceTypeCache: ttlcache.NewTTLCache[string, diskQuantities](nodeInfoCacheTTL),
		nodeTypeCache:     ttlcache.NewTTLCache[string, int32](nodeInfoCacheTTL),
		diskTypesCache:    ttlcache.NewTTLCache[diskTypeCacheKey, []string](nodeInfoCacheTTL),
	}
}

// Resolve describes the instance behind mp, dispatching on its machine kind. mp
// must provide InstanceID, and either InstanceType with ZoneID or
// LingjunNodeType.
func (r *NodeInfoResolver) Resolve(ctx context.Context, mp metadata.MetadataProvider) (*NodeInfo, error) {
	return r.resolve(ctx, mp, true)
}

func (r *NodeInfoResolver) resolve(ctx context.Context, mp metadata.MetadataProvider, wantQuantity bool) (*NodeInfo, error) {
	kind, err := mp.MachineKind()
	if err != nil {
		return nil, fmt.Errorf("determine machine kind: %w", err)
	}
	switch kind {
	case metadata.MachineKindLingjun:
		return r.resolveLingjun(ctx, mp, wantQuantity)
	case metadata.MachineKindECS:
		return r.resolveECS(ctx, mp, wantQuantity)
	default:
		return nil, fmt.Errorf("%w: machine kind %v", metadata.ErrUnknownMetadataKey, kind)
	}
}

func (r *NodeInfoResolver) resolveECS(ctx context.Context, mp metadata.MetadataProvider, wantQuantity bool) (*NodeInfo, error) {
	instanceType, err := mp.Get(metadata.InstanceType)
	if err != nil {
		return nil, fmt.Errorf("get instance type: %w", err)
	}
	zoneID, err := mp.Get(metadata.ZoneID)
	if err != nil {
		return nil, fmt.Errorf("get zone: %w", err)
	}
	info := &NodeInfo{ZoneID: zoneID}
	if wantQuantity {
		if err := r.fillQuantity(ctx, info, mp, instanceType); err != nil {
			return nil, err
		}
	}
	if err := r.fillDiskTypes(ctx, info, instanceType, zoneID); err != nil {
		return nil, err
	}
	return info, nil
}

func (r *NodeInfoResolver) fillQuantity(ctx context.Context, info *NodeInfo, mp metadata.MetadataProvider, instanceType string) error {
	quantities, err := r.instanceTypeCache.Get(ctx, instanceType, func() (diskQuantities, error) {
		normal, err := mp.DiskQuantity()
		if err != nil {
			return diskQuantities{}, err
		}
		highDensity, err := mp.DiskQuantityHighDensity()
		if err != nil && !errors.Is(err, metadata.ErrUnknownMetadataKey) {
			return diskQuantities{}, err
		}
		return diskQuantities{normal: normal, highDensity: highDensity}, nil
	})
	if err != nil {
		return fmt.Errorf("get disk quantity of instance type %s: %w", instanceType, err)
	}
	// Whether high density mode is enabled is per instance, not per type, so it
	// must not be cached with the quantities.
	info.Quantity = quantities.normal
	if quantities.highDensity > quantities.normal {
		highDensity, err := mp.IsHighDensityMode()
		if err != nil {
			return fmt.Errorf("check high density mode of %s: %w", instanceType, err)
		}
		if highDensity {
			info.Quantity = quantities.highDensity
		}
	}
	return nil
}

func (r *NodeInfoResolver) fillDiskTypes(ctx context.Context, info *NodeInfo, instanceType, zoneID string) error {
	diskTypes, err := r.diskTypesCache.Get(ctx, diskTypeCacheKey{instanceType, zoneID}, func() ([]string, error) {
		return GetAvailableDiskTypes(ctx, r.ecs, instanceType, zoneID, r.regionID)
	})
	if err != nil {
		return fmt.Errorf("get disk types of instance type %s in zone %s: %w", instanceType, zoneID, err)
	}
	info.DiskTypes = diskTypes
	return nil
}

func (r *NodeInfoResolver) resolveLingjun(ctx context.Context, mp metadata.MetadataProvider, wantQuantity bool) (*NodeInfo, error) {
	nodeType, err := mp.Get(metadata.LingjunNodeType)
	if err != nil {
		return nil, fmt.Errorf("get node type: %w", err)
	}
	if nodeType == "" {
		return nil, status.Error(codes.FailedPrecondition, "Lingjun node has no node type")
	}
	zoneID, err := mp.Get(metadata.ZoneID)
	if err != nil {
		return nil, fmt.Errorf("get zone: %w", err)
	}
	hpnZone, err := mp.Get(metadata.LingjunHpnZone)
	if err != nil && !errors.Is(err, metadata.ErrUnknownMetadataKey) {
		return nil, fmt.Errorf("get HPN zone: %w", err)
	}
	info := &NodeInfo{
		ZoneID:    zoneID,
		DiskTypes: ParseLingjunNodeDiskTypes(os.Getenv("EBS_CATEGORY_LINGJUN_SUPPORTED")),
		Lingjun:   true,
		HpnZone:   hpnZone,
	}
	if !wantQuantity {
		return info, nil
	}
	quantity, err := r.nodeTypeCache.Get(ctx, nodeType, func() (int32, error) {
		return mp.DiskQuantity()
	})
	if err != nil {
		return nil, fmt.Errorf("get disk quantity of node type %s: %w", nodeType, err)
	}
	info.Quantity = quantity
	return info, nil
}

// provider builds the metadata chain of an instance other than the local one.
// The probe order is only a hint: whichever fetcher answers the machine kind
// first makes the other skip its calls, and a wrong guess falls through to the
// other fetcher.
func (r *NodeInfoResolver) provider(ctx context.Context, instanceID string) metadata.MetadataProvider {
	m := metadata.NewEmptyMetadata()
	m.AddInstance(instanceID)
	enableECS := func() { m.EnableOpenAPI(r.ecs) }
	enableLingjun := func() {
		if r.eflo != nil {
			m.EnableEFLO(r.eflo)
		}
	}
	if strings.HasPrefix(instanceID, "i-") {
		enableECS()
		enableLingjun()
	} else {
		enableLingjun()
		enableECS()
	}
	return m.WithSession(ctx)
}

// GetNodeInfo answers ControllerGetNodeInfo for an arbitrary instance of the
// cluster, without relying on the instance metadata service of that instance.
func (r *NodeInfoResolver) GetNodeInfo(ctx context.Context, instanceID string) (*csi.ControllerGetNodeInfoResponse, error) {
	if instanceID == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id must not be empty")
	}
	logger := klog.FromContext(ctx)
	logger.V(2).Info("resolving node info", "instanceID", instanceID)

	// MAX_VOLUMES_PERNODE is a manual reservation: it replaces everything derived
	// from the cloud API, including the non-CSI attachments, like it does in the
	// node-side flow.
	maxVolumes, err := parseVolumeCountEnv()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err)
	}

	info, err := r.resolve(ctx, r.provider(ctx, instanceID), maxVolumes == 0)
	if err != nil {
		switch {
		case errors.Is(err, metadata.ErrInstanceNotFound):
			return nil, status.Errorf(codes.NotFound, "instance %s: %v", instanceID, err)
		case status.Code(err) != codes.Unknown:
			return nil, err
		default:
			return nil, status.Errorf(codes.Internal, "resolve instance %s: %v", instanceID, err)
		}
	}
	resp := &csi.ControllerGetNodeInfoResponse{
		MaxVolumesPerNode:  int64(maxVolumes),
		AccessibleTopology: nodeTopology(r.regionID, instanceID, info),
	}
	if maxVolumes > 0 {
		return resp, nil
	}
	if info.Quantity <= 0 {
		return nil, status.Errorf(codes.Internal, "instance %s reports no attachable disk", instanceID)
	}

	published, err := GetAttachedCloudDisks(ctx, r.ecs, instanceID, r.regionID)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list disks of instance %s: %v", instanceID, err)
	}
	resp.MaxVolumesPerNode = int64(info.Quantity)
	for _, diskID := range published {
		resp.PublishedVolumes = append(resp.PublishedVolumes, &csi.ControllerGetNodeInfoResponse_PublishedVolume{
			VolumeId: diskID,
		})
	}
	logger.V(2).Info("resolved node info", "instanceID", instanceID,
		"maxVolumes", info.Quantity, "publishedVolumes", len(published), "lingjun", info.Lingjun)
	return resp, nil
}

// nodeTopology returns the topology of a node, as reported by NodeGetInfo or
// ControllerGetNodeInfo. Both flows must report the same keys: existing PVs have
// node affinity rules that reference them.
func nodeTopology(regionID, instanceID string, info *NodeInfo) *csi.Topology {
	segments := map[string]string{
		common.ECSInstanceIDTopologyKey: instanceID,
		// TopologyZoneKey is always defined for existing persistent volumes
		TopologyZoneKey:         info.ZoneID,
		RegionalDiskTopologyKey: regionID,
	}
	if !GlobalConfigVar.PrivateTopologyKey {
		segments[v1.LabelTopologyZone] = info.ZoneID
	}
	if info.Lingjun {
		segments[metadata.LingjunWorkerLabel] = "true"
		if info.HpnZone != "" {
			segments[metadata.LingjunHpnZoneLabel] = info.HpnZone
		}
	}
	// The disk types a node supports are reported as topology, so that they reach
	// the node as labels (kubelet, then external-attacher), and so that they can
	// be used in StorageClass.allowedTopologies.
	for _, diskType := range info.DiskTypes {
		segments[NodeDiskTypeLabelPrefix+diskType] = "available"
	}
	return &csi.Topology{Segments: segments}
}
