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

package e2e

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/RedHatInsights/floorist/test/utils"
)

const namespace = "floorist-system"

// imageUnderTest is built and loaded into the kind cluster by `make test-e2e`. The suite
// deliberately does not build or load it: the Makefile owns that so a failure is reported
// against the build step instead of inside a spec.
func imageUnderTest() string {
	if img := os.Getenv("FLOORIST_E2E_IMG"); img != "" {
		return img
	}
	return "floorist:dev"
}

// cronJobName mirrors the controller's naming, which is the naming the ansible role used:
// the CronJob is "floorist-<floorplan>-exporter", not the FloorPlan's own name.
func cronJobName(floorPlan string) string { return "floorist-" + floorPlan + "-exporter" }

// kubectl runs kubectl in the project directory and returns its combined output.
func kubectl(args ...string) (string, error) {
	out, err := utils.Run(exec.Command("kubectl", args...))
	return string(out), err
}

// apply pipes a manifest into `kubectl apply -f -`.
func apply(manifest string) (string, error) {
	cmd := exec.Command("kubectl", "apply", "-f", "-")
	cmd.Stdin = strings.NewReader(manifest)
	out, err := utils.Run(cmd)
	return string(out), err
}

var _ = Describe("FloorPlan controller", Ordered, func() {
	BeforeAll(func() {
		By("installing the CRD")
		_, err := utils.Run(exec.Command("make", "install"))
		ExpectWithOffset(1, err).NotTo(HaveOccurred())

		By("deploying the controller manager")
		_, err = utils.Run(exec.Command("make", "deploy", "IMG="+imageUnderTest()))
		ExpectWithOffset(1, err).NotTo(HaveOccurred())

		By("waiting for the controller manager to be available")
		EventuallyWithOffset(1, func() error {
			out, err := kubectl("get", "deployment", "floorist-controller-manager",
				"-n", namespace, "-o", "jsonpath={.status.availableReplicas}")
			if err != nil {
				return err
			}
			if strings.TrimSpace(out) != "1" {
				return fmt.Errorf("controller-manager deployment has availableReplicas=%q, want 1", out)
			}
			return nil
		}, 3*time.Minute, 2*time.Second).Should(Succeed())
	})

	AfterAll(func() {
		_, _ = kubectl("delete", "floorplan", "--all", "-n", namespace, "--ignore-not-found")
		_, _ = kubectl("delete", "namespace", namespace, "--ignore-not-found")
	})

	// createSecrets writes the two secrets the dump Jobs read credentials from. The values
	// point at a database and an object store that do not exist: the e2e suite verifies the
	// plumbing (config, schedule, job template, entrypoint), not a successful dump, which
	// needs a live Postgres and S3 endpoint.
	createSecrets := func(name string) error {
		_, err := apply(fmt.Sprintf(`
apiVersion: v1
kind: Secret
metadata:
  name: %[1]s-db
  namespace: %[2]s
stringData:
  db.host: postgres.%[2]s.svc
  db.user: floorist
  db.password: not-a-real-password
  db.name: floorist
---
apiVersion: v1
kind: Secret
metadata:
  name: %[1]s-store
  namespace: %[2]s
stringData:
  bucket: floorist-e2e
  aws_region: us-east-1
  endpoint: http://minio.%[2]s.svc:9000
  aws_access_key_id: e2e
  aws_secret_access_key: e2e
`, name, namespace))
		return err
	}

	Context("a valid FloorPlan", func() {
		const name = "e2e-valid"

		BeforeAll(func() {
			Expect(createSecrets(name)).To(Succeed())
			_, err := apply(fmt.Sprintf(`
apiVersion: metrics.console.redhat.com/v1alpha1
kind: FloorPlan
metadata:
  name: %[1]s
  namespace: %[2]s
spec:
  database:
    secretName: %[1]s-db
  objectStore:
    secretName: %[1]s-store
  queries:
    - prefix: insights/e2e/table
      query: SELECT 1 AS id
`, name, namespace))
			ExpectWithOffset(1, err).NotTo(HaveOccurred())
		})

		It("creates a ConfigMap holding the rendered floorplan", func() {
			EventuallyWithOffset(1, func() error {
				out, err := kubectl("get", "configmap", name+"-floorplan", "-n", namespace,
					"-o", "jsonpath={.data.floorplan\\.yaml}")
				if err != nil {
					return err
				}
				if !strings.Contains(out, "insights/e2e/table") {
					return fmt.Errorf("rendered floorplan does not contain the prefix: %q", out)
				}
				if !strings.Contains(out, "SELECT 1 AS id") {
					return fmt.Errorf("rendered floorplan does not contain the query: %q", out)
				}
				return nil
			}, time.Minute, time.Second).Should(Succeed())
		})

		It("creates a CronJob that runs the exporter of the same image", func() {
			var schedule string
			EventuallyWithOffset(1, func() error {
				out, err := kubectl("get", "cronjob", cronJobName(name), "-n", namespace,
					"-o", "jsonpath={.spec.schedule}")
				schedule = strings.TrimSpace(out)
				return err
			}, time.Minute, time.Second).Should(Succeed())
			ExpectWithOffset(1, schedule).To(HaveSuffix("* * *"))

			By("verifying the job template")
			out, err := kubectl("get", "cronjob", cronJobName(name), "-n", namespace, "-o",
				"jsonpath={.spec.jobTemplate.spec.template.spec.containers[0].command[0]}")
			ExpectWithOffset(1, err).NotTo(HaveOccurred())
			ExpectWithOffset(1, strings.TrimSpace(out)).To(Equal("/exporter"))

			out, err = kubectl("get", "cronjob", cronJobName(name), "-n", namespace, "-o",
				"jsonpath={.spec.jobTemplate.spec.template.spec.containers[0].image}")
			ExpectWithOffset(1, err).NotTo(HaveOccurred())
			ExpectWithOffset(1, strings.TrimSpace(out)).To(Equal(imageUnderTest()))

			By("verifying the schedule is recorded in status")
			EventuallyWithOffset(1, func() error {
				out, err := kubectl("get", "floorplan", name, "-n", namespace,
					"-o", "jsonpath={.status.schedule}")
				if err != nil {
					return err
				}
				if strings.TrimSpace(out) != schedule {
					return fmt.Errorf("status.schedule=%q, cronjob schedule=%q", out, schedule)
				}
				return nil
			}, time.Minute, time.Second).Should(Succeed())

			By("verifying the Ready condition")
			out, err = kubectl("get", "floorplan", name, "-n", namespace, "-o",
				"jsonpath={.status.conditions[?(@.type=='Ready')].status}")
			ExpectWithOffset(1, err).NotTo(HaveOccurred())
			ExpectWithOffset(1, strings.TrimSpace(out)).To(Equal("True"))
		})

		It("runs the dump Job from the CronJob template", func() {
			// The dump itself cannot succeed without a database, but the container must
			// start: that is what proves the image really contains /exporter, that the
			// ConfigMap is mounted and that every secret key in the env exists.
			jobName := "e2e-manual-run"
			_, _ = kubectl("delete", "job", jobName, "-n", namespace, "--ignore-not-found")
			_, err := kubectl("create", "job", jobName, "-n", namespace, "--from", "cronjob/"+cronJobName(name))
			ExpectWithOffset(1, err).NotTo(HaveOccurred())

			EventuallyWithOffset(1, func() error {
				out, err := kubectl("get", "pod", "-l", "job-name="+jobName, "-n", namespace,
					"-o", "jsonpath={.items[0].status.containerStatuses[0].state}")
				if err != nil {
					return err
				}
				// running, or already terminated because the database is unreachable —
				// both mean the binary started. waiting means we are still pulling images.
				if strings.Contains(out, "running") || strings.Contains(out, "terminated") {
					return nil
				}
				return fmt.Errorf("container state %q: exporter has not started", out)
			}, 2*time.Minute, 2*time.Second).Should(Succeed())

			By("verifying the failure is a connection error, not a missing binary or config")
			logs, err := kubectl("logs", "-l", "job-name="+jobName, "-n", namespace, "--tail=50")
			ExpectWithOffset(1, err).NotTo(HaveOccurred())
			ExpectWithOffset(1, logs).NotTo(ContainSubstring("no such file or directory"))
			ExpectWithOffset(1, logs).NotTo(ContainSubstring("exec: \"/exporter\""))
		})
	})

	Context("an invalid FloorPlan", func() {
		const name = "e2e-invalid"

		It("reports the problem on the resource and creates no CronJob", func() {
			_, err := apply(fmt.Sprintf(`
apiVersion: metrics.console.redhat.com/v1alpha1
kind: FloorPlan
metadata:
  name: %[1]s
  namespace: %[2]s
spec:
  database:
    secretName: %[1]s-db
  objectStore:
    secretName: %[1]s-store
  queries:
    # Admitted by the CRD on purpose: the ansible CRD had no minLength either, and an
    # empty prefix would write into the bucket root. The controller has to reject it.
    - prefix: ""
      query: SELECT 1
`, name, namespace))
			ExpectWithOffset(1, err).NotTo(HaveOccurred())

			EventuallyWithOffset(1, func() error {
				out, err := kubectl("get", "floorplan", name, "-n", namespace, "-o",
					"jsonpath={.status.conditions[?(@.type=='Ready')].reason}")
				if err != nil {
					return err
				}
				if strings.TrimSpace(out) != "InvalidSpec" {
					return fmt.Errorf("Ready condition reason is %q, want InvalidSpec", out)
				}
				return nil
			}, time.Minute, time.Second).Should(Succeed())

			out, err := kubectl("get", "cronjob", cronJobName(name), "-n", namespace,
				"--ignore-not-found", "-o", "name")
			ExpectWithOffset(1, err).NotTo(HaveOccurred())
			ExpectWithOffset(1, strings.TrimSpace(out)).To(BeEmpty())

			By("verifying a warning event was recorded")
			out, err = kubectl("get", "events", "-n", namespace,
				"--field-selector", "reason=InvalidSpec")
			ExpectWithOffset(1, err).NotTo(HaveOccurred())
			ExpectWithOffset(1, out).To(ContainSubstring(name))
		})
	})
})
