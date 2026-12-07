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

package controller

import (
	"context"
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v2"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	metricsv1alpha1 "github.com/RedHatInsights/floorist/api/v1alpha1"
)

// FloorPlanReconciler reconciles a FloorPlan object — drop-in for floorist-operator roles/floorplan/tasks/main.yml
type FloorPlanReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=metrics.console.redhat.com,resources=floorplans,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=metrics.console.redhat.com,resources=floorplans/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=metrics.console.redhat.com,resources=floorplans/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=batch,resources=cronjobs,verbs=get;list;watch;create;update;patch;delete

// Schedule allocator — O2 in docs/spec/SPEC_DETAILED.md: schedule_step=5 skip 0 0
var scheduleStep = 5
var skipSchedules = map[string]bool{"0 0": true}

func usedSlots(list *metricsv1alpha1.FloorPlanList) map[string]bool {
	m := map[string]bool{}
	for _, fp := range list.Items {
		if fp.Status.Schedule == "" {
			continue
		}
		// "5 3 * * *" -> "5 3"
		parts := splitSchedule(fp.Status.Schedule)
		if len(parts) >= 2 {
			m[parts[0]+" "+parts[1]] = true
		}
	}
	return m
}

func splitSchedule(s string) []string {
	var out []string
	cur := ""
	for _, ch := range s {
		if ch == ' ' {
			if cur != "" {
				out = append(out, cur)
				cur = ""
			}
		} else {
			cur += string(ch)
		}
	}
	if cur != "" {
		out = append(out, cur)
	}
	return out
}

func availableSlots(step int) []string {
	var slots []string
	for h := range 24 {
		for m := 0; m < 60; m += step {
			slot := fmt.Sprintf("%d %d", m, h)
			if !skipSchedules[slot] {
				slots = append(slots, slot)
			}
		}
	}
	// Preserve generation order (chronological: hour major, minute minor) — matches Python operator range product.
	// Do not lexicographically sort "minute hour" strings, which would give 0 10 before 5 0.
	return slots
}

func allocateSchedule(existing string, used map[string]bool) string {
	if existing != "" {
		return existing
	}
	for _, slot := range availableSlots(scheduleStep) {
		if !used[slot] {
			return slot + " * * *"
		}
	}
	return "0 1 * * *" // fallback
}

func flooristImage() string {
	img := os.Getenv("FLOORIST_IMAGE")
	if img == "" {
		img = "quay.io/redhat-services-prod/insights-management-tenant/insights-floorist/floorist"
	}
	if tag := os.Getenv("FLOORIST_IMAGE_TAG"); tag != "" {
		if !strings.Contains(img, ":") {
			return fmt.Sprintf("%s:%s", img, tag)
		}
		return img
	}
	if strings.Contains(img, ":") {
		return img
	}
	return fmt.Sprintf("%s:%s", img, "latest")
}

func (r *FloorPlanReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	var fp metricsv1alpha1.FloorPlan
	if err := r.Get(ctx, req.NamespacedName, &fp); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	// O2: allocate schedule
	var list metricsv1alpha1.FloorPlanList
	if err := r.List(ctx, &list); err != nil {
		return ctrl.Result{}, err
	}
	used := usedSlots(&list)
	// Remove self if already counted (so we don't block ourselves on requeue)
	if fp.Status.Schedule != "" {
		parts := splitSchedule(fp.Status.Schedule)
		if len(parts) >= 2 {
			delete(used, parts[0]+" "+parts[1])
		}
	}
	schedule := allocateSchedule(fp.Status.Schedule, used)

	// Status
	if fp.Status.Schedule != schedule {
		fp.Status.Schedule = schedule
		if err := r.Status().Update(ctx, &fp); err != nil {
			return ctrl.Result{}, err
		}
	}

	// Validate queries: prefix and query must be non-empty (CRD validation covers API, but handle existing invalid CRs)
	for i, q := range fp.Spec.Queries {
		if q.Prefix == "" {
			return ctrl.Result{}, fmt.Errorf("query %d: prefix must not be empty (would create bucket-root path)", i)
		}
		if q.Query == "" {
			return ctrl.Result{}, fmt.Errorf("query %d: query must not be empty", i)
		}
	}
	// O3: ConfigMap {{name}}-floorplan — use yaml.Marshal to correctly escape multiline SQL and YAML-sensitive text.
	type cmEntry struct {
		Prefix    string `yaml:"prefix"`
		Query     string `yaml:"query"`
		Chunksize *int32 `yaml:"chunksize,omitempty"`
	}
	cmEntries := make([]cmEntry, 0, len(fp.Spec.Queries))
	for _, q := range fp.Spec.Queries {
		cmEntries = append(cmEntries, cmEntry{Prefix: q.Prefix, Query: q.Query, Chunksize: q.Chunksize})
	}
	yamlBytes, err2 := yaml.Marshal(cmEntries)
	if err2 != nil {
		return ctrl.Result{}, err2
	}
	yamlQueries := string(yamlBytes)
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: fp.Name + "-floorplan", Namespace: fp.Namespace},
	}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, cm, func() error {
		if cm.Data == nil {
			cm.Data = map[string]string{}
		}
		cm.Data["floorplan.yaml"] = yamlQueries
		return controllerutil.SetControllerReference(&fp, cm, r.Scheme)
	}); err != nil {
		return ctrl.Result{}, err
	}

	// O4/O5: CronJob floorist-{{name}}-exporter
	suspend := false
	if fp.Spec.Suspend != nil {
		suspend = *fp.Spec.Suspend
	}
	cron := &batchv1.CronJob{
		ObjectMeta: metav1.ObjectMeta{Name: "floorist-" + fp.Name + "-exporter", Namespace: fp.Namespace},
	}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, cron, func() error {
		cron.Labels = map[string]string{"app": fp.Name + "-floorist", "pod": "floorist-" + fp.Name + "-exporter", "service": "floorist"}
		cron.Annotations = map[string]string{"ignore-check.kube-linter.io/default-service-account": "not used, k8s API access not required"}
		cron.Spec.Schedule = schedule
		cron.Spec.Suspend = &suspend
		cron.Spec.ConcurrencyPolicy = batchv1.ForbidConcurrent
		fh := int32(1)
		sh := int32(3)
		cron.Spec.FailedJobsHistoryLimit = &fh
		cron.Spec.SuccessfulJobsHistoryLimit = &sh
		cron.Spec.JobTemplate.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyNever
		tp := int64(30)
		cron.Spec.JobTemplate.Spec.Template.Spec.TerminationGracePeriodSeconds = &tp
		falseVal := false
		cron.Spec.JobTemplate.Spec.Template.Spec.AutomountServiceAccountToken = &falseVal
		// container
		res := fp.Spec.Resources
		if res == nil {
			// Default 20m/32Mi -> 100m/256Mi with headroom (was Python 50m/250Mi -> 100m/500Mi defaults/main.yml:7, bench Go 8 MB vs Python 120 MB)
			// Intentionally lower than original Python drop-in: Go uses ~15x less memory, verified via BENCH.md
			res = &corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: mustParseQuantity("20m"), corev1.ResourceMemory: mustParseQuantity("32Mi")},
				Limits:   corev1.ResourceList{corev1.ResourceCPU: mustParseQuantity("100m"), corev1.ResourceMemory: mustParseQuantity("256Mi")},
			}
		}
		logLevel := fp.Spec.LogLevel
		if logLevel == "" {
			logLevel = "INFO"
		}
		cron.Spec.JobTemplate.Spec.Template.Spec.Containers = []corev1.Container{{
			Name:            "floorist-" + fp.Name + "-exporter",
			Image:           flooristImage(),
			Command:         []string{"/exporter"},
			ImagePullPolicy: corev1.PullIfNotPresent,
			Env: []corev1.EnvVar{
				{Name: "AWS_BUCKET", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: fp.Spec.ObjectStore.SecretName}, Key: "bucket"}}},
				{Name: "AWS_REGION", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: fp.Spec.ObjectStore.SecretName}, Key: "aws_region"}}},
				{Name: "AWS_ENDPOINT", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: fp.Spec.ObjectStore.SecretName}, Key: "endpoint"}}},
				{Name: "AWS_ACCESS_KEY_ID", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: fp.Spec.ObjectStore.SecretName}, Key: "aws_access_key_id"}}},
				{Name: "AWS_SECRET_ACCESS_KEY", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: fp.Spec.ObjectStore.SecretName}, Key: "aws_secret_access_key"}}},
				{Name: "POSTGRES_SERVICE_HOST", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: fp.Spec.Database.SecretName}, Key: "db.host"}}},
				{Name: "POSTGRESQL_USER", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: fp.Spec.Database.SecretName}, Key: "db.user"}}},
				{Name: "POSTGRESQL_PASSWORD", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: fp.Spec.Database.SecretName}, Key: "db.password"}}},
				{Name: "POSTGRESQL_DATABASE", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: fp.Spec.Database.SecretName}, Key: "db.name"}}},
				{Name: "FLOORPLAN_FILE", Value: "/tmp/floorplan/floorplan.yaml"},
				{Name: "LOGLEVEL", Value: logLevel},
			},
			Resources:    *res,
			VolumeMounts: []corev1.VolumeMount{{Name: "floorplan-volume", MountPath: "/tmp/floorplan"}},
		}}
		cron.Spec.JobTemplate.Spec.Template.Spec.Volumes = []corev1.Volume{{
			Name:         "floorplan-volume",
			VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: fp.Name + "-floorplan"}}},
		}}
		return controllerutil.SetControllerReference(&fp, cron, r.Scheme)
	})
	if err != nil {
		logger.Error(err, "reconcile CronJob")
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// SetupWithManager sets up the controller with the Manager.
func mustParseQuantity(s string) resource.Quantity { q, _ := resource.ParseQuantity(s); return q }

func (r *FloorPlanReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&metricsv1alpha1.FloorPlan{}).
		Owns(&corev1.ConfigMap{}).
		Owns(&batchv1.CronJob{}).
		Complete(r)
}
