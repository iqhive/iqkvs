package sqlkv

// durabilityState supplies the common store layout with a durability hook.
type durabilityState struct{}

// The common Close path can call this hook even when no worker is configured.
func (s *Store) stopDurability() { _ = s.durabilityState }
