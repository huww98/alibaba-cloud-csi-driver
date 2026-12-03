package metadata

import "context"

// StaticMetadata provides values that are already known to the caller to the
// provider chain.
type StaticMetadata map[MetadataKey]any

func (m StaticMetadata) GetAny(_ *mcontext, key MetadataKey) (any, error) {
	if v, ok := m[key]; ok {
		return v, nil
	}
	return nil, ErrUnknownMetadataKey
}

// NewEmptyMetadata returns a provider chain without the providers of the local
// environment, for callers that describe something other than the local node: an
// arbitrary instance (ControllerGetNodeInfo) or the node being reconciled (the
// labeler). The caller enables the fetchers it needs (EnableOpenAPI, EnableEFLO)
// in the order that suits what it describes.
//
// The returned Metadata must not be used concurrently: callers get a session
// with WithSession, which shares the caches of the fetchers.
func NewEmptyMetadata() *Metadata {
	return &Metadata{ctx: context.Background()}
}

// AddInstance seeds the chain with the instance to describe.
func (m *Metadata) AddInstance(instanceID string) {
	m.providers = append(m.providers, StaticMetadata{InstanceID: instanceID})
}
