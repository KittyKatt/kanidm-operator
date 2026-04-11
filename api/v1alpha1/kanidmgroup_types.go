/*
Copyright 2026.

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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// KanidmGroupSpec defines the desired state of KanidmGroup.
type KanidmGroupSpec struct {
	// Name defines the desired name of the created group in Kanidm.
	// +operator-sdk:csv:customresourcedefinitions:type=spec
	Name string `json:"name"`

	// Name defines the description of the desired group in Kanidm.
	// +operator-sdk:csv:customresourcedefinitions:type=spec
	Description string `json:"description,omitempty"`

	// Members defines the list of Kanidm identities that should belong to this group.
	// +operator-sdk:csv:customresourcedefinitions:type=spec
	Members []string `json:"members,omitempty"`

	// KanidmRef defines details about how to connect to the target Kanidm server.
	// +operator-sdk:csv:customresourcedefinitions:type=spec
	KanidmRef KanidmRef `json:"kanidmRef"`
}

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

// KanidmGroupStatus defines the observed state of KanidmGroup.
type KanidmGroupStatus struct {
	// Ready defines if the resource has been successfully reconciled with the target Kanidm server.
	// +operator-sdk:csv:customresourcedefinitions:type=status
	Ready bool `json:"ready"`

	// UUID defines the Kanidm internal UUID of the group object.
	// +operator-sdk:csv:customresourcedefinitions:type=status
	UUID string `json:"uuid"`

	// SPN defines the full service principal name of the Kanidm group.
	// +operator-sdk:csv:customresourcedefinitions:type=status
	SPN string `json:"spn"`

	// Conditions store the status conditions of the Kanidm group
	// +operator-sdk:csv:customresourcedefinitions:type=status
	Conditions []metav1.Condition `json:"conditions,omitempty" patchStrategy:"merge" patchMergeKey:"type" protobuf:"bytes,1,rep,name=conditions"`
}

// +kubebuilder:object:root=true

// KanidmGroup is the Schema for the kanidmgroups API.
// +kubebuilder:subresource:status
type KanidmGroup struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   KanidmGroupSpec   `json:"spec,omitempty"`
	Status KanidmGroupStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// KanidmGroupList contains a list of KanidmGroup.
type KanidmGroupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []KanidmGroup `json:"items"`
}

func init() {
	SchemeBuilder.Register(&KanidmGroup{}, &KanidmGroupList{})
}
