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
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"gopkg.in/yaml.v2"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	metricsv1alpha1 "github.com/RedHatInsights/floorist/api/v1alpha1"
)

var _ = Describe("FloorPlan Controller", func() {
	var (
		ctx         context.Context
		resourceSeq int
		reconciler  *FloorPlanReconciler
		recorder    *record.FakeRecorder
	)

	BeforeEach(func() {
		ctx = context.Background()
		recorder = record.NewFakeRecorder(32)
		reconciler = &FloorPlanReconciler{
			Client:   k8sClient,
			Scheme:   k8sClient.Scheme(),
			Recorder: recorder,
		}
	})

	// newFloorPlan creates a FloorPlan with a name unique to the spec that called it.
	newFloorPlan := func(spec metricsv1alpha1.FloorPlanSpec) *metricsv1alpha1.FloorPlan {
		resourceSeq++
		fp := &metricsv1alpha1.FloorPlan{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("test-resource-%d", resourceSeq),
				Namespace: "default",
			},
			Spec: spec,
		}
		Expect(k8sClient.Create(ctx, fp)).To(Succeed())
		DeferCleanup(func() {
			Expect(k8sClient.Delete(ctx, fp)).To(Succeed())
			Eventually(func() bool {
				return apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{
					Name: fp.Name, Namespace: fp.Namespace,
				}, &metricsv1alpha1.FloorPlan{}))
			}).Should(BeTrue())
		})
		return fp
	}

	validSpec := func() metricsv1alpha1.FloorPlanSpec {
		return metricsv1alpha1.FloorPlanSpec{
			Database:    metricsv1alpha1.DatabaseSpec{SecretName: "test-db"},
			ObjectStore: metricsv1alpha1.ObjectStoreSpec{SecretName: "test-store"},
			Queries:     []metricsv1alpha1.FlooristQuery{{Prefix: "insights/test", Query: "SELECT 1"}},
		}
	}

	reconcileFloorPlan := func(fp *metricsv1alpha1.FloorPlan) reconcile.Result {
		res, err := reconciler.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Name: fp.Name, Namespace: fp.Namespace},
		})
		Expect(err).NotTo(HaveOccurred())
		return res
	}

	It("creates the ConfigMap and CronJob and records the schedule", func() {
		fp := newFloorPlan(validSpec())
		res := reconcileFloorPlan(fp)
		Expect(res.RequeueAfter).To(Equal(resyncInterval))

		By("verifying the ConfigMap holds valid, escaped YAML")
		cm := &corev1.ConfigMap{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: fp.Name + "-floorplan", Namespace: "default"}, cm)).To(Succeed())
		var parsed []map[string]any
		Expect(yaml.Unmarshal([]byte(cm.Data["floorplan.yaml"]), &parsed)).To(Succeed())
		Expect(parsed[0]["prefix"]).To(Equal("insights/test"))
		Expect(parsed[0]["query"]).To(Equal("SELECT 1"))

		By("verifying the CronJob runs the exporter of the floorist image")
		cron := &batchv1.CronJob{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: cronJobName(fp.Name), Namespace: "default"}, cron)).To(Succeed())
		Expect(cron.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Command).To(Equal([]string{"/exporter"}))
		Expect(cron.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Image).To(ContainSubstring("floorist"))
		Expect(cron.Spec.Schedule).NotTo(BeEmpty())

		By("verifying the labels selectors rely on are present")
		wantLabels := map[string]string{
			"app":     fp.Name + "-floorist",
			"pod":     cronJobName(fp.Name),
			"service": "floorist",
		}
		for k, v := range wantLabels {
			Expect(cron.Labels).To(HaveKeyWithValue(k, v))
			Expect(cron.Spec.JobTemplate.Labels).To(HaveKeyWithValue(k, v))
			Expect(cron.Spec.JobTemplate.Spec.Template.Labels).To(HaveKeyWithValue(k, v))
		}

		By("verifying the previous operator's default resources")
		resources := cron.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Resources
		Expect(resources.Requests.Cpu().String()).To(Equal("50m"))
		Expect(resources.Requests.Memory().String()).To(Equal("250Mi"))
		Expect(resources.Limits.Cpu().String()).To(Equal("100m"))
		Expect(resources.Limits.Memory().String()).To(Equal("500Mi"))

		By("verifying the status is complete")
		updated := &metricsv1alpha1.FloorPlan{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: fp.Name, Namespace: "default"}, updated)).To(Succeed())
		Expect(updated.Status.Schedule).To(Equal(cron.Spec.Schedule))
		Expect(updated.Status.ObservedGeneration).To(Equal(updated.Generation))
		cond := meta.FindStatusCondition(updated.Status.Conditions, conditionReady)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
	})

	It("replaces stale ConfigMap keys but keeps foreign labels and annotations", func() {
		fp := newFloorPlan(validSpec())
		reconcileFloorPlan(fp)

		cm := &corev1.ConfigMap{}
		key := types.NamespacedName{Name: fp.Name + "-floorplan", Namespace: "default"}
		Expect(k8sClient.Get(ctx, key, cm)).To(Succeed())
		cm.Data["leftover.yaml"] = "stale: true"
		Expect(k8sClient.Update(ctx, cm)).To(Succeed())

		cron := &batchv1.CronJob{}
		cronKey := types.NamespacedName{Name: cronJobName(fp.Name), Namespace: "default"}
		Expect(k8sClient.Get(ctx, cronKey, cron)).To(Succeed())
		cron.Labels["cost-center"] = "42"
		cron.Annotations["argocd.argoproj.io/tracking-id"] = "floorplans:metrics.console.redhat.com/FloorPlan:default/x"
		// A hand-edited schedule is corrected by the next reconcile.
		cron.Spec.Schedule = "1 1 * * *"
		Expect(k8sClient.Update(ctx, cron)).To(Succeed())

		reconcileFloorPlan(fp)

		Expect(k8sClient.Get(ctx, key, cm)).To(Succeed())
		Expect(cm.Data).NotTo(HaveKey("leftover.yaml"))
		Expect(cm.Data).To(HaveKey("floorplan.yaml"))

		Expect(k8sClient.Get(ctx, cronKey, cron)).To(Succeed())
		Expect(cron.Labels).To(HaveKeyWithValue("cost-center", "42"))
		Expect(cron.Annotations).To(HaveKey("argocd.argoproj.io/tracking-id"))
		Expect(cron.Spec.Schedule).NotTo(Equal("1 1 * * *"))
	})

	It("merges resource overrides per key", func() {
		spec := validSpec()
		spec.Resources = &corev1.ResourceRequirements{
			Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")},
		}
		fp := newFloorPlan(spec)
		reconcileFloorPlan(fp)

		cron := &batchv1.CronJob{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: cronJobName(fp.Name), Namespace: "default"}, cron)).To(Succeed())
		resources := cron.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Resources
		Expect(resources.Limits.Memory().String()).To(Equal("2Gi"))
		Expect(resources.Limits.Cpu().String()).To(Equal("100m"))
		Expect(resources.Requests.Memory().String()).To(Equal("250Mi"))
		Expect(resources.Requests.Cpu().String()).To(Equal("50m"))
	})

	It("reports an invalid spec without retrying it", func() {
		spec := validSpec()
		spec.Queries = []metricsv1alpha1.FlooristQuery{{Query: "SELECT 1"}}
		fp := newFloorPlan(spec)

		res := reconcileFloorPlan(fp)
		Expect(res.Requeue).To(BeFalse())
		Expect(res.RequeueAfter).To(BeZero())

		By("verifying the failure is visible on the resource")
		updated := &metricsv1alpha1.FloorPlan{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: fp.Name, Namespace: "default"}, updated)).To(Succeed())
		cond := meta.FindStatusCondition(updated.Status.Conditions, conditionReady)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal(reasonInvalidSpec))
		Expect(updated.Status.ObservedGeneration).To(Equal(updated.Generation))
		Expect(updated.Status.Schedule).To(BeEmpty())

		By("verifying no CronJob was created for it")
		err := k8sClient.Get(ctx, types.NamespacedName{Name: cronJobName(fp.Name), Namespace: "default"}, &batchv1.CronJob{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue())

		By("verifying a warning event was emitted")
		Expect(recorder.Events).To(Receive(ContainSubstring(reasonInvalidSpec)))
	})

	It("gives two FloorPlans different schedule slots", func() {
		first := newFloorPlan(validSpec())
		second := newFloorPlan(validSpec())
		reconcileFloorPlan(first)
		reconcileFloorPlan(second)

		schedules := map[string]string{}
		for _, fp := range []*metricsv1alpha1.FloorPlan{first, second} {
			updated := &metricsv1alpha1.FloorPlan{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: fp.Name, Namespace: "default"}, updated)).To(Succeed())
			Expect(updated.Status.Schedule).NotTo(BeEmpty())
			schedules[fp.Name] = updated.Status.Schedule
		}
		Expect(schedules[first.Name]).NotTo(Equal(schedules[second.Name]))
	})

	It("releases a slot that another FloorPlan already owns", func() {
		const slot = "45 3 * * *"
		first := newFloorPlan(validSpec())
		second := newFloorPlan(validSpec())

		By("pinning both FloorPlans to the same slot")
		for _, fp := range []*metricsv1alpha1.FloorPlan{first, second} {
			updated := &metricsv1alpha1.FloorPlan{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: fp.Name, Namespace: "default"}, updated)).To(Succeed())
			updated.Status.Schedule = slot
			Expect(k8sClient.Status().Update(ctx, updated)).To(Succeed())
		}

		By("reconciling the loser")
		strictlyOlderFirst := olderFloorPlan(first, second)
		Expect(strictlyOlderFirst).To(Equal(!olderFloorPlan(second, first)),
			"exactly one of the two must win the slot")
		loser, winner := second, first
		if !strictlyOlderFirst {
			loser, winner = first, second
		}

		res := reconcileFloorPlan(loser)
		Expect(res.Requeue).To(BeTrue())

		updated := &metricsv1alpha1.FloorPlan{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: loser.Name, Namespace: "default"}, updated)).To(Succeed())
		Expect(updated.Status.Schedule).To(BeEmpty())

		By("verifying the winner keeps its slot")
		reconcileFloorPlan(winner)
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: winner.Name, Namespace: "default"}, updated)).To(Succeed())
		Expect(updated.Status.Schedule).To(Equal(slot))

		By("verifying the next reconcile of the loser picks a different slot")
		res = reconcileFloorPlan(loser)
		Expect(res.Requeue).To(BeFalse())
		Expect(res.RequeueAfter).To(Equal(resyncInterval))
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: loser.Name, Namespace: "default"}, updated)).To(Succeed())
		Expect(updated.Status.Schedule).NotTo(BeEmpty())
		Expect(updated.Status.Schedule).NotTo(Equal(slot))
	})

	It("suspends the CronJob when the spec asks for it", func() {
		spec := validSpec()
		suspended := true
		spec.Suspend = &suspended
		fp := newFloorPlan(spec)
		reconcileFloorPlan(fp)

		cron := &batchv1.CronJob{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: cronJobName(fp.Name), Namespace: "default"}, cron)).To(Succeed())
		Expect(cron.Spec.Suspend).NotTo(BeNil())
		Expect(*cron.Spec.Suspend).To(BeTrue())
	})

	It("does nothing when the FloorPlan is gone", func() {
		_, err := reconciler.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Name: "does-not-exist", Namespace: "default"},
		})
		Expect(err).NotTo(HaveOccurred())
	})

	It("uses the log level from the spec", func() {
		spec := validSpec()
		spec.LogLevel = "DEBUG"
		fp := newFloorPlan(spec)
		reconcileFloorPlan(fp)

		cron := &batchv1.CronJob{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: cronJobName(fp.Name), Namespace: "default"}, cron)).To(Succeed())
		env := map[string]string{}
		for _, e := range cron.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Env {
			env[e.Name] = e.Value
		}
		Expect(env["LOGLEVEL"]).To(Equal("DEBUG"))
		Expect(env["FLOORPLAN_FILE"]).To(Equal("/tmp/floorplan/floorplan.yaml"))
		Expect(strings.TrimSpace(env["FLOORPLAN_FILE"])).NotTo(BeEmpty())
	})
})
