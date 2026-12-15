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

// FlooristQuery defines prefix+query+chunksize.
//
// Unknown fields are preserved: the previous (ansible) CRD declared the item as
// x-kubernetes-preserve-unknown-fields and rendered the whole item into the floorplan
// ConfigMap, so consumers that added extra keys must keep them. The exporter ignores keys
// it does not know.
//
// +kubebuilder:pruning:PreserveUnknownFields
type FlooristQuery struct {
	// Prefix is the S3 prefix for the parquet dataset.
	Prefix string `json:"prefix"`
	// Query is the SQL query to execute.
	Query string `json:"query"`
	// Chunksize is the number of rows per parquet object. A missing value selects the
	// exporter default; 0 writes the whole result set as a single object.
	// +optional
	Chunksize *int64 `json:"chunksize,omitempty"`
}

// FloorPlanSpec defines the desired state of FloorPlan — F1-F8 in docs/spec/SPEC_DETAILED.md
type FloorPlanSpec struct {
	// Database points at the secret holding the database credentials.
	Database DatabaseSpec `json:"database"`
	// ObjectStore points at the secret holding the S3 credentials.
	ObjectStore ObjectStoreSpec `json:"objectStore"`
	// Queries is the list of prefix/query pairs to export.
	//
	// No list-level or per-item validation markers are declared on purpose: the previous
	// CRD accepted empty lists and empty strings, and the exporter validates entries at
	// run time. Adding admission validation here would make already stored FloorPlans
	// unwritable.
	Queries []FlooristQuery `json:"queries"`
	// Resources overrides the per-key defaults (requests 50m/250Mi, limits 100m/500Mi).
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`
	// Suspend stops new CronJob executions without deleting the resources.
	// +optional
	// +kubebuilder:default:=false
	Suspend *bool `json:"suspend,omitempty"`
	// LogLevel sets the exporter log level.
	// +optional
	// +kubebuilder:default:="INFO"
	LogLevel string `json:"logLevel,omitempty"`
}

// FloorPlanStatus defines the observed state.
//
// The status object stays freeform on purpose: the previous CRD declared
// x-kubernetes-preserve-unknown-fields, so any other field written by a consumer must
// survive an update. Fields are modelled one at a time as they become necessary.
//
// +kubebuilder:pruning:PreserveUnknownFields
type FloorPlanStatus struct {
	// Schedule is the computed cron schedule (e.g. "5 3 * * *") used for slot dedup.
	// +optional
	Schedule string `json:"schedule,omitempty"`
	// Conditions reports the reconciliation state. Ready and Degraded are set by the
	// controller; Successful is set on the FloorPlan's Jobs.
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// ObservedGeneration is the metadata.generation last reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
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
