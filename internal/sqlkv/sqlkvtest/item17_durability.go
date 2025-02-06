package sqlkvtest

// No core durability operation is exposed, so there is no durability call
// for the retry audit to exercise.
func durabilityInvokers() []AuditInvoker { return nil }
