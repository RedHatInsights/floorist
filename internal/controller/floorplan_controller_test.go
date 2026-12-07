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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"gopkg.in/yaml.v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	metricsv1alpha1 "github.com/RedHatInsights/floorist/api/v1alpha1"
)

var _ = Describe("FloorPlan Controller", func() {
	Context("When reconciling a resource", func() {
		const resourceName = "test-resource"

		ctx := context.Background()

		typeNamespacedName := types.NamespacedName{
			Name:      resourceName,
			Namespace: "default", // TODO(user):Modify as needed
		}
		floorplan := &metricsv1alpha1.FloorPlan{}

		BeforeEach(func() {
			By("creating the custom resource for the Kind FloorPlan")
			err := k8sClient.Get(ctx, typeNamespacedName, floorplan)
			if err != nil && errors.IsNotFound(err) {
				resource := &metricsv1alpha1.FloorPlan{
					ObjectMeta: metav1.ObjectMeta{
						Name:      resourceName,
						Namespace: "default",
					},
					Spec: metricsv1alpha1.FloorPlanSpec{
						Database:    metricsv1alpha1.DatabaseSpec{SecretName: "test-db"},
						ObjectStore: metricsv1alpha1.ObjectStoreSpec{SecretName: "test-store"},
						Queries:     []metricsv1alpha1.FlooristQuery{{Prefix: "insights/test", Query: "SELECT 1"}},
					},
				}
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}
		})

		AfterEach(func() {
			// TODO(user): Cleanup logic after each test, like removing the resource instance.
			resource := &metricsv1alpha1.FloorPlan{}
			err := k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())

			By("Cleanup the specific resource instance FloorPlan")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())
		})
		It("should successfully reconcile the resource", func() {
			By("Reconciling the created resource")
			controllerReconciler := &FloorPlanReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			By("Verifying ConfigMap YAML is valid and escaped")
			cm := &corev1.ConfigMap{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: resourceName + "-floorplan", Namespace: "default"}, cm)).To(Succeed())
			Expect(cm.Data["floorplan.yaml"]).To(ContainSubstring("prefix:"))
			var parsed []map[string]interface{}
			Expect(yaml.Unmarshal([]byte(cm.Data["floorplan.yaml"]), &parsed)).To(Succeed())
			Expect(parsed[0]["prefix"]).To(Equal("insights/test"))

			By("Verifying CronJob runs /exporter not /operator")
			cron := &batchv1.CronJob{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "floorist-" + resourceName + "-exporter", Namespace: "default"}, cron)).To(Succeed())
			Expect(cron.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Command).To(Equal([]string{"/exporter"}))
			Expect(cron.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Image).To(ContainSubstring("floorist"))
		})
	})
})
