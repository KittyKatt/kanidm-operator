package controller

const (
	// Event types
	eventTypeNormal = "Normal"

	// Error messages
	errorSecretKeyNotFound = "SecretKeyNotFound"

	// Reasons for events and conditions
	reasonAttributesMatch = "AttributesMatch"
	reasonFinalizing      = "Finalizing"
	reasonReconciling     = "Reconciling"

	// Condition types
	typeExists           = "Exists"
	typeDegraded         = "Degraded"
	typePosixInitialized = "PosixInitialized"
)
