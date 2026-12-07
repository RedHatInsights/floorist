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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// DatabaseSpec mirrors floorist-operator CRD spec.database.secretName
type DatabaseSpec struct {
	// SecretName containing db.host, db.user, db.password, db.name
	SecretName string `json:"secretName"`
}

// ObjectStoreSpec mirrors spec.objectStore.secretName
type ObjectStoreSpec struct {
	SecretName string `json:"secretName"`
}

// FlooristQuery defines prefix+query+chunksize
type FlooristQuery struct {
	// Prefix is the S3 prefix for the parquet dataset (required, non-empty).
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Prefix string `json:"prefix"`
	// Query is the SQL query to execute (required, non-empty).
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Query     string `json:"query"`
	Chunksize *int32 `json:"chunksize,omitempty"`
}

// FloorPlanSpec defines the desired state of FloorPlan — F1-F8 in docs/spec/SPEC_DETAILED.md
type FloorPlanSpec struct {
	Database    DatabaseSpec    `json:"database"`
	ObjectStore ObjectStoreSpec `json:"objectStore"`
	// Queries must contain at least one entry with non-empty prefix and query.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinItems=1
	Queries []FlooristQuery `json:"queries"`
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`
	// +optional
	// +kubebuilder:default:=false
	Suspend *bool `json:"suspend,omitempty"`
	// +optional
	// +kubebuilder:default:="INFO"
	LogLevel string `json:"logLevel,omitempty"`
}

// FloorPlanStatus defines the observed state — F9 status.schedule
type FloorPlanStatus struct {
	// Schedule is the computed cron schedule (e.g. "5 3 * * *") used for slot dedup
	// +optional
	Schedule string `json:"schedule,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=fp

// FloorPlan is the Schema for the floorplans API
type FloorPlan struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   FloorPlanSpec   `json:"spec,omitempty"`
	Status FloorPlanStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// FloorPlanList contains a list of FloorPlan
type FloorPlanList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []FloorPlan `json:"items"`
}

func init() {
	SchemeBuilder.Register(&FloorPlan{}, &FloorPlanList{})
}
