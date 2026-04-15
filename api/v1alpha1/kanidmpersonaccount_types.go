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

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// KanidmPersonAccountSpec defines the desired state of KanidmPersonAccount.
type KanidmPersonAccountSpec struct {
	// DisplayName defines the desired display name of the created person account in Kanidm.
	// +operator-sdk:csv:customresourcedefinitions:type=spec
	DisplayName string `json:"displayName"`

	// Mail defines the list of email addresses for the created person account in Kanidm.
	// +operator-sdk:csv:customresourcedefinitions:type=spec
	// +optional
	Mail []string `json:"mail,omitempty"`

	// PosixAttributes defines the POSIX/UNIX attributes of a person account in Kanidm.
	// Unsetting this value after any initialization of POSIX attributes does not unset them in Kanidm
	// and only stops the operator from managing them.
	// +operator-sdk:csv:customresourcedefinitions:type=spec
	// +optional
	PosixAttributes *KanidmPersonAccountPosixAttributes `json:"posixAttributes"`

	// GenerateResetToken requests creation of a credential reset token for the person account on initial reconciliation.
	// To request a subsequent reset token, update the annotation
	// "kanidm.k8ekat.dev/force-token-reset" with a new value.
	// +operator-sdk:csv:customresourcedefinitions:type=spec
	// +optional
	GenerateResetToken bool `json:"generateResetToken,omitempty"`

	// KanidmRef defines details about how to connect to the target Kanidm server.
	// +operator-sdk:csv:customresourcedefinitions:type=spec
	KanidmRef KanidmRef `json:"kanidmRef"`
}

// KanidmPersonPosixAttributes defines the desired state of the POSIX attributes of a KanidmPersonAccount.
type KanidmPersonAccountPosixAttributes struct {
	// Shell defines the desired POSIX login shell for the person account.
	// +operator-sdk:csv:customresourcedefinitions:type=spec
	// +optional
	Shell string `json:"shell,omitempty"`

	// GidNumber defines the desired POSIX UID/GID of the created person account and their user group.
	// +operator-sdk:csv:customresourcedefinitions:type=spec
	// +optional
	GidNumber string `json:"gidnumber,omitempty"`
}

// KanidmPersonAccountStatus defines the observed state of KanidmPersonAccount.
type KanidmPersonAccountStatus struct {
	// Ready defines if the resource has been successfully reconciled with the target Kanidm server.
	// +operator-sdk:csv:customresourcedefinitions:type=status
	Ready bool `json:"ready"`

	// UUID defines the Kanidm internal UUID of the person account object.
	// +operator-sdk:csv:customresourcedefinitions:type=status
	UUID string `json:"uuid"`

	// SPN defines the full service principal name of the Kanidm person account.
	// +operator-sdk:csv:customresourcedefinitions:type=status
	SPN string `json:"spn"`

	// GID represents the POSIX GID number of the Kanidm person account.
	// +operator-sdk:csv:customresourcedefinitions:type=status
	GID string `json:"gid,omitempty"`

	// ResetTokenCreatedAt records when the last reset token was created.
	// +operator-sdk:csv:customresourcedefinitions:type=status
	ResetTokenCreatedAt *metav1.Time `json:"resetTokenCreatedAt,omitempty"`

	// ResetTokenExpiresAt records when the last reset token expires.
	// +operator-sdk:csv:customresourcedefinitions:type=status
	ResetTokenExpiresAt *metav1.Time `json:"resetTokenExpiresAt,omitempty"`

	// ResetTokenRequestID tracks the last processed request marker to avoid reprocessing.
	// +operator-sdk:csv:customresourcedefinitions:type=status
	ResetTokenRequestID string `json:"resetTokenRequestID,omitempty"`

	// Conditions stores the status conditions of the Kanidm person account.
	// +operator-sdk:csv:customresourcedefinitions:type=status
	Conditions []metav1.Condition `json:"conditions,omitempty" patchStrategy:"merge" patchMergeKey:"type" protobuf:"bytes,1,rep,name=conditions"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status

// KanidmPersonAccount is the Schema for the kanidmpersonaccounts API.
type KanidmPersonAccount struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   KanidmPersonAccountSpec   `json:"spec,omitempty"`
	Status KanidmPersonAccountStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// KanidmPersonAccountList contains a list of KanidmPersonAccount.
type KanidmPersonAccountList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []KanidmPersonAccount `json:"items"`
}

func init() {
	SchemeBuilder.Register(&KanidmPersonAccount{}, &KanidmPersonAccountList{})
}
