package v1alpha1

// KanidmRef defines the Kanidm instance this Group should be applied to.
type KanidmRef struct {
	// URL defines the hostname that the target Kanidm server can be accessed at.
	// +operator-sdk:csv:customresourcedefinitions:type=spec
	URL string `json:"url"`

	// SecretRef defines information about the Secret to pull Kanidm service account credentials from.
	// +operator-sdk:csv:customresourcedefinitions:type=spec
	SecretRef KanidmAdminSecretRef `json:"secretRef"`
}

// KanidmAdminSecretRef defines information about the Secret to pull the admin credentials from.
type KanidmAdminSecretRef struct {
	// Namespace defines the namespace that the Kanidm service account secret lives in.
	// +operator-sdk:csv:customresourcedefinitions:type=spec
	Namespace string `json:"namespace"`

	// Name defines the name of the secret to get Kanidm service account token from.
	// +operator-sdk:csv:customresourcedefinitions:type=spec
	Name string `json:"secretName"`

	// SecretKey defines the key in the secret to get the Kanidm service account token from.
	// +operator-sdk:csv:customresourcedefinitions:type=spec
	SecretKey string `json:"secretKey"`
}
