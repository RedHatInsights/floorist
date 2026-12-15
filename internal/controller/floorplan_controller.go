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
	"errors"
	"fmt"
	"maps"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v2"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	metricsv1alpha1 "github.com/RedHatInsights/floorist/api/v1alpha1"
)

const (
	// defaultFlooristImage is the image the CronJobs run when FLOORIST_IMAGE is not set.
	defaultFlooristImage = "quay.io/redhat-services-prod/insights-management-tenant/insights-floorist/floorist"
	// exporterCommand is the entry point of the exporter in the floorist image. The image
	// follows the operator convention (ENTRYPOINT ["/manager"]), so a dump Job has to name
	// the exporter explicitly.
	exporterCommand = "/exporter"
	// kubeLinterAnnotation keeps kube-linter from flagging the missing service account.
	kubeLinterAnnotation = "ignore-check.kube-linter.io/default-service-account"

	// Label keys shared by the CronJob, its job template and its pod template. They mirror the
	// labels the ansible role set, so existing selectors and dashboards keep working.
	labelApp     = "app"
	labelPod     = "pod"
	labelService = "service"

	// conditionReady reports whether the ConfigMap and CronJob of a FloorPlan are current.
	conditionReady = "Ready"

	reasonReconciled     = "Reconciled"
	reasonInvalidSpec    = "InvalidSpec"
	reasonNoScheduleSlot = "NoScheduleSlot"
	reasonOwnerConflict  = "OwnerConflict"
	reasonResourceFailed = "ResourceFailed"
	reasonScheduleLost   = "ScheduleConflict"
	resyncInterval       = 15 * time.Minute
)

// FloorPlanReconciler reconciles a FloorPlan object — drop-in for floorist-operator roles/floorplan/tasks/main.yml
type FloorPlanReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	// Recorder emits the events that make a rejected spec visible in kubectl describe. It is
	// optional so that the reconciler can be constructed in tests without an API server.
	Recorder record.EventRecorder
}

// +kubebuilder:rbac:groups=metrics.console.redhat.com,resources=floorplans,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=metrics.console.redhat.com,resources=floorplans/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=metrics.console.redhat.com,resources=floorplans/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=batch,resources=cronjobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch

// cronJobName is the name of the CronJob that owns the dump Jobs of a FloorPlan.
func cronJobName(floorPlanName string) string { return "floorist-" + floorPlanName + "-exporter" }

// Schedule allocator — O2 in docs/spec/SPEC_DETAILED.md: schedule_step=5 skip 0 0
var scheduleStep = 5
var skipSchedules = map[string]bool{"0 0": true}

// errNoFreeScheduleSlot is returned when every slot of the 24h grid is taken. Returning a
// fixed slot instead (as the first draft did) hands out a schedule that another FloorPlan
// already uses, so the two dump against each other's idea of "the" slot.
var errNoFreeScheduleSlot = errors.New("no free cron schedule slot left")

// errAlreadyOwned reports a child object that another controller owns. Adopting it is unsafe
// and retrying cannot help, so it is reported as a condition instead of an endless retry.
var errAlreadyOwned = errors.New("object is already controlled by another owner")

func usedSlots(list *metricsv1alpha1.FloorPlanList) map[string]bool {
	m := map[string]bool{}
	for _, fp := range list.Items {
		if slot, ok := slotOf(fp.Status.Schedule); ok {
			m[slot] = true
		}
	}
	return m
}

// slotOf reduces a cron schedule ("5 3 * * *") to the minute/hour pair that identifies a slot
// ("5 3").
func slotOf(schedule string) (string, bool) {
	parts := splitSchedule(schedule)
	if len(parts) < 2 {
		return "", false
	}
	return parts[0] + " " + parts[1], true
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

// allocateSchedule keeps the slot already recorded in status and otherwise returns the first
// free slot in chronological order.
func allocateSchedule(existing string, used map[string]bool) (string, error) {
	if existing != "" {
		return existing, nil
	}
	for _, slot := range availableSlots(scheduleStep) {
		if !used[slot] {
			return slot + " * * *", nil
		}
	}
	return "", errNoFreeScheduleSlot
}

// flooristImage resolves the exporter image reference. FLOORIST_IMAGE_TAG is only appended when
// FLOORIST_IMAGE carries no tag of its own: a registry port (registry.example.com:5000/floorist)
// is not a tag, so the last ':' is compared with the last '/'.
func flooristImage() string {
	img := os.Getenv("FLOORIST_IMAGE")
	if img == "" {
		img = defaultFlooristImage
	}
	if hasImageTag(img) {
		return img
	}
	tag := os.Getenv("FLOORIST_IMAGE_TAG")
	if tag == "" {
		tag = "latest"
	}
	return img + ":" + tag
}

func hasImageTag(ref string) bool {
	return strings.LastIndex(ref, ":") > strings.LastIndex(ref, "/")
}

// mergeResources applies the previous operator's per-key defaults. A FloorPlan that sets only
// limits.cpu keeps the default memory limit and both default requests; replacing the whole
// ResourceRequirements struct instead would drop every key the CR did not spell out, and a CR
// without spec.resources would fall back to whatever the controller hard-coded.
func mergeResources(spec *corev1.ResourceRequirements) corev1.ResourceRequirements {
	out := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    mustParseQuantity("50m"),
			corev1.ResourceMemory: mustParseQuantity("250Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    mustParseQuantity("100m"),
			corev1.ResourceMemory: mustParseQuantity("500Mi"),
		},
	}
	if spec == nil {
		return out
	}
	for name, q := range spec.Requests {
		out.Requests[name] = q.DeepCopy()
	}
	for name, q := range spec.Limits {
		out.Limits[name] = q.DeepCopy()
	}
	return out
}

func mustParseQuantity(s string) resource.Quantity {
	q, err := resource.ParseQuantity(s)
	if err != nil {
		panic(fmt.Sprintf("invalid quantity %q: %v", s, err))
	}
	return q
}

// mergeMaps copies src onto dst without dropping keys that somebody else added (cost tags,
// ArgoCD tracking labels, ...). A nil dst is replaced by a copy of src.
func mergeMaps(dst, src map[string]string) map[string]string {
	out := make(map[string]string, len(dst)+len(src))
	maps.Copy(out, dst)
	maps.Copy(out, src)
	return out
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

	// Validate before touching the cluster: an invalid spec must not consume a schedule slot.
	if err := validateQueries(fp.Spec.Queries); err != nil {
		return r.reject(ctx, &fp, reasonInvalidSpec, err)
	}

	schedule, err := r.scheduleFor(ctx, &fp)
	if err != nil {
		if errors.Is(err, errNoFreeScheduleSlot) {
			return r.reject(ctx, &fp, reasonNoScheduleSlot, err)
		}
		return ctrl.Result{}, err
	}

	yamlQueries, err := renderFloorplan(fp.Spec.Queries)
	if err != nil {
		return r.reject(ctx, &fp, reasonInvalidSpec, err)
	}

	// Children first, status last: a status.schedule that no CronJob backs would be a lie, and
	// the reconcile result reports whether anything else is missing.
	if err := r.ensureConfigMap(ctx, &fp, yamlQueries); err != nil {
		return r.failed(ctx, &fp, reasonResourceFailed, err)
	}
	if err := r.ensureCronJob(ctx, &fp, schedule); err != nil {
		return r.failed(ctx, &fp, reasonResourceFailed, err)
	}

	// The status write is the allocation's compare-and-swap point.
	if err := r.setStatus(ctx, &fp, schedule, reasonReconciled, "ConfigMap and CronJob are up to date", metav1.ConditionTrue); err != nil {
		return ctrl.Result{}, err
	}

	// Two FloorPlans reconciled concurrently may both have seen the same slot as free. Now that
	// the claim is durable, the loser releases it and lets the next reconcile pick another one.
	lost, err := r.scheduleClaimedByOther(ctx, &fp, schedule)
	if err != nil {
		return ctrl.Result{}, err
	}
	if lost {
		logger.Info("schedule slot was already claimed by an older FloorPlan, releasing it", "schedule", schedule)
		if err := r.releaseSchedule(ctx, &fp); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil
	}

	logger.V(1).Info("reconciled FloorPlan", "schedule", schedule)
	// Periodic resync: a hand-edited CronJob schedule is corrected even if no watch fires, and a
	// duplicated allocation is revisited.
	return ctrl.Result{RequeueAfter: resyncInterval}, nil
}

// scheduleFor returns the slot of fp, allocating one when status has none yet.
//
// The allocation lists FloorPlans cluster-wide. The previous operator resolved its lookup to
// its own namespace because that is where kubernetes.core.k8s defaults to; a cluster-wide list
// gives the same answer for the single-namespace installs that exist today and keeps slots
// unique if a FloorPlan is ever reconciled from more than one namespace.
func (r *FloorPlanReconciler) scheduleFor(ctx context.Context, fp *metricsv1alpha1.FloorPlan) (string, error) {
	var list metricsv1alpha1.FloorPlanList
	if err := r.List(ctx, &list); err != nil {
		return "", err
	}
	used := usedSlots(&list)
	if slot, ok := slotOf(fp.Status.Schedule); ok {
		// Do not block ourselves on requeue.
		delete(used, slot)
	}
	return allocateSchedule(fp.Status.Schedule, used)
}

// scheduleClaimedByOther reports whether an older FloorPlan already holds the slot. The older
// object wins, so the outcome does not depend on reconcile order.
func (r *FloorPlanReconciler) scheduleClaimedByOther(ctx context.Context, fp *metricsv1alpha1.FloorPlan, schedule string) (bool, error) {
	slot, ok := slotOf(schedule)
	if !ok {
		return false, nil
	}
	var list metricsv1alpha1.FloorPlanList
	if err := r.List(ctx, &list); err != nil {
		return false, err
	}
	var claims []*metricsv1alpha1.FloorPlan
	for i := range list.Items {
		other := &list.Items[i]
		if other.UID == fp.UID {
			continue
		}
		if otherSlot, ok := slotOf(other.Status.Schedule); ok && otherSlot == slot {
			claims = append(claims, other)
		}
	}
	if len(claims) == 0 {
		return false, nil
	}
	// The pair (creationTimestamp, uid) decides, so both sides reach the same conclusion no
	// matter in which order they reconcile. metav1.Time has second resolution, which makes ties
	// common enough to be worth handling.
	for _, other := range claims {
		if olderFloorPlan(other, fp) {
			return true, nil
		}
	}
	return false, nil
}

// olderFloorPlan reports whether a wins the slot against b.
func olderFloorPlan(a, b *metricsv1alpha1.FloorPlan) bool {
	if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		return a.CreationTimestamp.Before(&b.CreationTimestamp)
	}
	return string(a.UID) < string(b.UID)
}

// releaseSchedule gives the slot back by clearing status.schedule.
func (r *FloorPlanReconciler) releaseSchedule(ctx context.Context, fp *metricsv1alpha1.FloorPlan) error {
	key := client.ObjectKeyFromObject(fp)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var latest metricsv1alpha1.FloorPlan
		if err := r.Get(ctx, key, &latest); err != nil {
			return err
		}
		if latest.Status.Schedule == "" {
			return nil
		}
		latest.Status.Schedule = ""
		return r.Status().Update(ctx, &latest)
	})
}

// setStatus records the schedule and the Ready condition. Conflicts are retried so that a
// concurrently written status does not turn into a reconcile error.
func (r *FloorPlanReconciler) setStatus(
	ctx context.Context,
	fp *metricsv1alpha1.FloorPlan,
	schedule, reason, message string,
	ready metav1.ConditionStatus,
) error {
	key := client.ObjectKeyFromObject(fp)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var latest metricsv1alpha1.FloorPlan
		if err := r.Get(ctx, key, &latest); err != nil {
			return err
		}
		changed := false
		if schedule != "" && latest.Status.Schedule != schedule {
			latest.Status.Schedule = schedule
			changed = true
		}
		if latest.Status.ObservedGeneration != latest.Generation {
			latest.Status.ObservedGeneration = latest.Generation
			changed = true
		}
		if meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type:               conditionReady,
			Status:             ready,
			Reason:             reason,
			Message:            message,
			ObservedGeneration: latest.Generation,
		}) {
			changed = true
		}
		if !changed {
			return nil
		}
		return r.Status().Update(ctx, &latest)
	})
}

// reject ends the reconciliation of a spec that cannot produce a working CronJob. The error is
// user input, so it must not be retried with exponential backoff: it becomes a Warning event and
// a Ready=False condition, and the reconcile stops until metadata.generation changes (the
// controller watches the object, so an edit wakes it up again).
func (r *FloorPlanReconciler) reject(ctx context.Context, fp *metricsv1alpha1.FloorPlan, reason string, cause error) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("rejecting FloorPlan", "reason", reason, "error", cause)
	r.event(fp, corev1.EventTypeWarning, reason, cause.Error())
	if err := r.setStatus(ctx, fp, "", reason, cause.Error(), metav1.ConditionFalse); err != nil {
		// Reporting the condition failed for an infrastructure reason; retry that, not the spec.
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// failed reports an infrastructure error. The reconcile is retried with backoff, and the
// condition (best effort) keeps the failure visible in kubectl describe.
func (r *FloorPlanReconciler) failed(ctx context.Context, fp *metricsv1alpha1.FloorPlan, reason string, cause error) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Error(cause, "reconcile failed", "reason", reason)
	r.event(fp, corev1.EventTypeWarning, reason, cause.Error())
	if errors.Is(cause, errAlreadyOwned) {
		// Retrying cannot clear a foreign controller reference.
		if err := r.setStatus(ctx, fp, "", reason, cause.Error(), metav1.ConditionFalse); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}
	_ = r.setStatus(ctx, fp, "", reason, cause.Error(), metav1.ConditionFalse)
	return ctrl.Result{}, cause
}

func (r *FloorPlanReconciler) event(fp *metricsv1alpha1.FloorPlan, eventType, reason, message string) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Event(fp, eventType, reason, message)
}

// validateQueries mirrors the check the exporter performs at run time. It lives here as well so
// a broken spec is reported on the FloorPlan instead of in a failing Job's logs.
func validateQueries(queries []metricsv1alpha1.FlooristQuery) error {
	for i, q := range queries {
		if q.Prefix == "" {
			return fmt.Errorf("query %d: prefix must not be empty (would create a bucket-root path)", i)
		}
		if q.Query == "" {
			return fmt.Errorf("query %d: query must not be empty", i)
		}
		if q.Chunksize != nil && *q.Chunksize < 0 {
			return fmt.Errorf("query %d: chunksize must not be negative", i)
		}
	}
	return nil
}

// renderFloorplan turns the CR entries into the floorplan.yaml the exporter reads. yaml.Marshal
// escapes multiline SQL and YAML-sensitive text, so the file round-trips byte for byte.
func renderFloorplan(queries []metricsv1alpha1.FlooristQuery) (string, error) {
	type cmEntry struct {
		Prefix    string `yaml:"prefix"`
		Query     string `yaml:"query"`
		Chunksize *int64 `yaml:"chunksize,omitempty"`
	}
	entries := make([]cmEntry, 0, len(queries))
	for _, q := range queries {
		entries = append(entries, cmEntry{Prefix: q.Prefix, Query: q.Query, Chunksize: q.Chunksize})
	}
	out, err := yaml.Marshal(entries)
	if err != nil {
		return "", fmt.Errorf("render floorplan: %w", err)
	}
	return string(out), nil
}

func (r *FloorPlanReconciler) ensureConfigMap(ctx context.Context, fp *metricsv1alpha1.FloorPlan, yamlQueries string) error {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: fp.Name + "-floorplan", Namespace: fp.Namespace},
	}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, cm, func() error {
		// Replace the whole map: leftover keys from an earlier version (or from a human) are
		// mounted next to the generated file and the exporter would pick the wrong one.
		cm.Data = map[string]string{"floorplan.yaml": yamlQueries}
		return r.setOwner(fp, cm)
	})
	return err
}

func (r *FloorPlanReconciler) ensureCronJob(ctx context.Context, fp *metricsv1alpha1.FloorPlan, schedule string) error {
	suspend := fp.Spec.Suspend != nil && *fp.Spec.Suspend
	logLevel := fp.Spec.LogLevel
	if logLevel == "" {
		logLevel = "INFO"
	}
	name := cronJobName(fp.Name)
	// The exporter image serves no metrics endpoint and the dump is a short-lived Job, so there
	// is no liveness probe and no port. The previous Python image exposed :9000 and was probed
	// with `pgrep -f python`; both were dropped with the Python process they monitored.
	labels := map[string]string{
		labelApp:     fp.Name + "-floorist",
		labelPod:     name,
		labelService: "floorist",
	}

	cron := &batchv1.CronJob{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fp.Namespace},
	}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, cron, func() error {
		cron.Labels = mergeMaps(cron.Labels, labels)
		cron.Annotations = mergeMaps(cron.Annotations, map[string]string{
			kubeLinterAnnotation: "not used, k8s API access not required",
		})
		// Jobs created by this CronJob carry the jobTemplate labels, and the pods carry the pod
		// template labels. Without them `oc get jobs -l pod=<cronjob>` — used by the operator's
		// stage test, by dashboards and by cleanup — selects nothing.
		cron.Spec.JobTemplate.Name = name
		cron.Spec.JobTemplate.Namespace = fp.Namespace
		cron.Spec.JobTemplate.Labels = mergeMaps(cron.Spec.JobTemplate.Labels, labels)

		cron.Spec.Schedule = schedule
		cron.Spec.Suspend = &suspend
		cron.Spec.ConcurrencyPolicy = batchv1.ForbidConcurrent
		failed := int32(1)
		successful := int32(3)
		cron.Spec.FailedJobsHistoryLimit = &failed
		cron.Spec.SuccessfulJobsHistoryLimit = &successful

		podSpec := &cron.Spec.JobTemplate.Spec.Template
		podSpec.Labels = mergeMaps(podSpec.Labels, labels)
		podSpec.Spec.RestartPolicy = corev1.RestartPolicyNever
		gracePeriod := int64(30)
		podSpec.Spec.TerminationGracePeriodSeconds = &gracePeriod
		automount := false
		podSpec.Spec.AutomountServiceAccountToken = &automount
		resources := mergeResources(fp.Spec.Resources)
		podSpec.Spec.Containers = []corev1.Container{{
			Name:            name,
			Image:           flooristImage(),
			Command:         []string{exporterCommand},
			ImagePullPolicy: corev1.PullIfNotPresent,
			Env:             exporterEnv(fp, logLevel),
			Resources:       resources,
			VolumeMounts: []corev1.VolumeMount{{
				Name:      "floorplan-volume",
				MountPath: "/tmp/floorplan",
			}},
		}}
		podSpec.Spec.Volumes = []corev1.Volume{{
			Name: "floorplan-volume",
			VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: fp.Name + "-floorplan"},
			}},
		}}
		return r.setOwner(fp, cron)
	})
	return err
}

// exporterEnv is the environment of a dump Job: the object store and database credentials come
// from the two secrets referenced by the spec.
func exporterEnv(fp *metricsv1alpha1.FloorPlan, logLevel string) []corev1.EnvVar {
	secret := func(secretName, key string) *corev1.EnvVarSource {
		return &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: secretName},
			Key:                  key,
		}}
	}
	store := fp.Spec.ObjectStore.SecretName
	database := fp.Spec.Database.SecretName
	return []corev1.EnvVar{
		{Name: "AWS_BUCKET", ValueFrom: secret(store, "bucket")},
		{Name: "AWS_REGION", ValueFrom: secret(store, "aws_region")},
		{Name: "AWS_ENDPOINT", ValueFrom: secret(store, "endpoint")},
		{Name: "AWS_ACCESS_KEY_ID", ValueFrom: secret(store, "aws_access_key_id")},
		{Name: "AWS_SECRET_ACCESS_KEY", ValueFrom: secret(store, "aws_secret_access_key")},
		{Name: "POSTGRES_SERVICE_HOST", ValueFrom: secret(database, "db.host")},
		{Name: "POSTGRESQL_USER", ValueFrom: secret(database, "db.user")},
		{Name: "POSTGRESQL_PASSWORD", ValueFrom: secret(database, "db.password")},
		{Name: "POSTGRESQL_DATABASE", ValueFrom: secret(database, "db.name")},
		{Name: "FLOORPLAN_FILE", Value: "/tmp/floorplan/floorplan.yaml"},
		{Name: "LOGLEVEL", Value: logLevel},
	}
}

// setOwner marks obj as owned by fp so that deleting the FloorPlan garbage collects it.
func (r *FloorPlanReconciler) setOwner(fp *metricsv1alpha1.FloorPlan, obj client.Object) error {
	err := controllerutil.SetControllerReference(fp, obj, r.Scheme)
	if err == nil {
		return nil
	}
	var alreadyOwned *controllerutil.AlreadyOwnedError
	if errors.As(err, &alreadyOwned) {
		return fmt.Errorf("%w: %s/%s", errAlreadyOwned, obj.GetNamespace(), obj.GetName())
	}
	return err
}

// SetupWithManager sets up the controller with the Manager.
func (r *FloorPlanReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorderFor("floorplan-controller")
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&metricsv1alpha1.FloorPlan{}).
		Owns(&corev1.ConfigMap{}).
		Owns(&batchv1.CronJob{}).
		Complete(r)
}
