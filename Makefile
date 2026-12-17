# Image URL to use all building/pushing image targets.
IMG ?= floorist:dev
# KIND_CLUSTER is the cluster kind-create creates and test-e2e tests against.
KIND_CLUSTER ?= floorist-e2e
# FIPS_CHECK_IMAGE is a local-only tag for the builder stage used by verify-fips.
FIPS_CHECK_IMAGE ?= floorist-fips-check
# ENVTEST_K8S_VERSION refers to the version of kubebuilder assets to be downloaded by envtest binary.
ENVTEST_K8S_VERSION = 1.31.0

# Get the currently used golang install path (in GOPATH/bin, unless GOBIN is set)
ifeq (,$(shell go env GOBIN))
GOBIN=$(shell go env GOPATH)/bin
else
GOBIN=$(shell go env GOBIN)
endif

# CONTAINER_TOOL defines the container tool to be used for building images.
# Be aware that the target commands are only tested with Docker which is
# scaffolded by default. However, you might want to replace it to use other
# tools. (i.e. podman)
CONTAINER_TOOL ?= docker

# Setting SHELL to bash allows bash commands to be executed by recipes.
# Options are set to exit when a recipe line exits non-zero or a piped command fails.
SHELL = /usr/bin/env bash -o pipefail
.SHELLFLAGS = -ec

.PHONY: all
all: build

##@ General

# The help target prints out all targets with their descriptions organized
# beneath their categories. The categories are represented by '##@' and the
# target descriptions by '##'. The awk command is responsible for reading the
# entire set of makefiles included in this invocation, looking for lines of the
# file as xyz: ## something, and then pretty-format the target and help. Then,
# if there's a line with ##@ something, that gets pretty-printed as a category.
# More info on the usage of ANSI control characters for terminal formatting:
# https://en.wikipedia.org/wiki/ANSI_escape_code#SGR_parameters
# More info on the awk command:
# http://linuxcommand.org/lc3_adv_awk.php

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

##@ Development

.PHONY: manifests
manifests: controller-gen ## Generate WebhookConfiguration, ClusterRole and CustomResourceDefinition objects.
	$(CONTROLLER_GEN) rbac:roleName=manager-role crd webhook paths="./..." output:crd:artifacts:config=config/crd/bases

.PHONY: generate
generate: controller-gen ## Generate code containing DeepCopy, DeepCopyInto, and DeepCopyObject method implementations.
	$(CONTROLLER_GEN) object:headerFile="hack/boilerplate.go.txt" paths="./..."

.PHONY: fmt
fmt: ## Run go fmt against code.
	go fmt ./...

.PHONY: vet
vet: ## Run go vet against code.
	go vet ./...

# test does not generate code: a test run must not dirty the working tree, so
# generated artifacts are checked separately by verify-generated (and by CI).
.PHONY: test
test: envtest ## Run the unit and integration tests (excludes e2e).
	KUBEBUILDER_ASSETS="$(shell $(ENVTEST) use $(ENVTEST_K8S_VERSION) --bin-dir $(LOCALBIN) -p path)" \
		go test -race -count=1 $$(go list ./... | grep -v /e2e) -coverprofile cover.out

.PHONY: kind-create
kind-create: ## Create the kind cluster used by test-e2e.
	kind create cluster --name $(KIND_CLUSTER) --wait 60s

.PHONY: kind-delete
kind-delete: ## Delete the kind cluster used by test-e2e.
	kind delete cluster --name $(KIND_CLUSTER)

# The cluster is created by the caller (kind-create locally, helm/kind-action in CI) so that
# the suite never races a "cluster already exists" error and never reports a green run on a
# cluster it failed to create.
.PHONY: test-e2e
test-e2e: docker-build ## Run the e2e suite against $(KIND_CLUSTER).
	kind load docker-image $(IMG) --name $(KIND_CLUSTER)
	FLOORIST_E2E_IMG=$(IMG) go test ./test/e2e/ -count=1 -v -ginkgo.v

# test-integration needs an object store that is actually running; `make test` must not.
# FLOORIST_S3_ENDPOINT defaults to localstack on :4566 (see docs/spec/TEST_MATRIX.md); the
# MinIO from `make test-stack-up` works too:
#   FLOORIST_S3_ENDPOINT=http://127.0.0.1:9000 make test-integration
.PHONY: test-integration
test-integration: ## Run the opt-in integration tests (needs an S3 endpoint, localstack by default).
	FLOORIST_INTEGRATION=1 go test -count=1 -run Integration -v ./internal/exporter/

# The Python exporter's suite in tests/ needs PostgreSQL and MinIO. It takes them from the
# template Konflux's integration test deploys, not from a compose file, so operator and
# exporter are exercised against the same manifests in both places.
.PHONY: test-stack-up
test-stack-up: ## Deploy the PostgreSQL and MinIO test stack into the current cluster.
	./scripts/test_env_local.sh up

.PHONY: test-stack-forward
test-stack-forward: ## Forward the test stack's PostgreSQL and MinIO ports to localhost.
	./scripts/test_env_local.sh forward

.PHONY: test-stack-down
test-stack-down: ## Delete the test stack's namespace.
	./scripts/test_env_local.sh down

.PHONY: lint
lint: golangci-lint ## Run golangci-lint linter
	$(GOLANGCI_LINT) run

.PHONY: lint-fix
lint-fix: golangci-lint ## Run golangci-lint linter and perform fixes
	$(GOLANGCI_LINT) run --fix

# The Dockerfile asserts that both binaries carry Go's native FIPS 140-3 module
# (GOFIPS140=v1.0.0). Nothing in the source tree can prove that: the module is chosen by a
# build setting, so the claim is checked by compiling and running a test inside the
# builder stage, which is where the setting lives.
.PHONY: verify-fips
verify-fips: ## Verify the image binaries use the native FIPS 140-3 module.
	$(CONTAINER_TOOL) build --target builder -t $(FIPS_CHECK_IMAGE) .
	$(CONTAINER_TOOL) run --rm --env FLOORIST_EXPECT_FIPS=1 $(FIPS_CHECK_IMAGE) \
		go test -count=1 -run TestFIPSModule -v ./internal/buildinfo/

##@ Build

.PHONY: build
build: manifests generate fmt vet ## Build the manager and the exporter binaries into bin/.
	go build -o bin/manager ./cmd/main.go
	go build -o bin/exporter ./cmd/exporter

.PHONY: run
run: manifests generate fmt vet ## Run a controller from your host.
	go run ./cmd/main.go

# If you wish to build the manager image targeting other platforms you can use the --platform flag.
# (i.e. docker build --platform linux/arm64). However, you must enable docker buildKit for it.
# More info: https://docs.docker.com/develop/develop-images/build_enhancements/
.PHONY: docker-build
docker-build: ## Build docker image with the manager.
	$(CONTAINER_TOOL) build -t ${IMG} .

.PHONY: docker-push
docker-push: ## Push docker image with the manager.
	$(CONTAINER_TOOL) push ${IMG}

# PLATFORMS defines the target platforms for the manager image be built to provide support to multiple
# architectures. (i.e. make docker-buildx IMG=myregistry/mypoperator:0.0.1). To use this option you need to:
# - be able to use docker buildx. More info: https://docs.docker.com/build/buildx/
# - have enabled BuildKit. More info: https://docs.docker.com/develop/develop-images/build_enhancements/
# - be able to push the image to your registry (i.e. if you do not set a valid value via IMG=<myregistry/image:<tag>> then the export will fail)
# To adequately provide solutions that are compatible with multiple platforms, you should consider using this option.
PLATFORMS ?= linux/arm64,linux/amd64,linux/s390x,linux/ppc64le
.PHONY: docker-buildx
docker-buildx: ## Build and push docker image for the manager for cross-platform support
	# copy existing Dockerfile and insert --platform=${BUILDPLATFORM} into Dockerfile.cross, and preserve the original Dockerfile
	sed -e '1 s/\(^FROM\)/FROM --platform=\$$\{BUILDPLATFORM\}/; t' -e ' 1,// s//FROM --platform=\$$\{BUILDPLATFORM\}/' Dockerfile > Dockerfile.cross
	- $(CONTAINER_TOOL) buildx create --name floorist-builder
	$(CONTAINER_TOOL) buildx use floorist-builder
	- $(CONTAINER_TOOL) buildx build --push --platform=$(PLATFORMS) --tag ${IMG} -f Dockerfile.cross .
	- $(CONTAINER_TOOL) buildx rm floorist-builder
	rm Dockerfile.cross

# kustomize-manifests renders config/ with IMG substituted, working on a copy so that
# `kustomize edit set image` cannot rewrite config/manager/kustomization.yaml in the tree.
.PHONY: kustomize-manifests
kustomize-manifests: kustomize
	rm -rf $(LOCALBIN)/manifests && cp -r config $(LOCALBIN)/manifests
	cd $(LOCALBIN)/manifests/manager && $(KUSTOMIZE) edit set image controller=$(IMG)
	$(KUSTOMIZE) build $(LOCALBIN)/manifests/default

.PHONY: build-installer
build-installer: manifests generate kustomize-manifests ## Generate a consolidated YAML with CRDs and deployment.
	mkdir -p dist
	$(KUSTOMIZE) build $(LOCALBIN)/manifests/default > dist/install.yaml

##@ Deployment

ifndef ignore-not-found
  ignore-not-found = false
endif

.PHONY: install
install: manifests kustomize ## Install CRDs into the K8s cluster specified in ~/.kube/config.
	$(KUSTOMIZE) build config/crd | $(KUBECTL) apply -f -

.PHONY: uninstall
uninstall: manifests kustomize ## Uninstall CRDs from the K8s cluster specified in ~/.kube/config. Call with ignore-not-found=true to ignore resource not found errors during deletion.
	$(KUSTOMIZE) build config/crd | $(KUBECTL) delete --ignore-not-found=$(ignore-not-found) -f -

.PHONY: deploy
deploy: manifests kustomize-manifests ## Deploy controller (image IMG) to the cluster in ~/.kube/config.
	$(KUSTOMIZE) build $(LOCALBIN)/manifests/default | $(KUBECTL) apply -f -

.PHONY: undeploy
undeploy: kustomize ## Undeploy controller from the K8s cluster specified in ~/.kube/config. Call with ignore-not-found=true to ignore resource not found errors during deletion.
	$(KUSTOMIZE) build config/default | $(KUBECTL) delete --ignore-not-found=$(ignore-not-found) -f -

##@ Dependencies

## Location to install dependencies to
LOCALBIN ?= $(shell pwd)/bin
$(LOCALBIN):
	mkdir -p $(LOCALBIN)

## Tool Binaries
KUBECTL ?= kubectl
KUSTOMIZE ?= $(LOCALBIN)/kustomize
CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen
ENVTEST ?= $(LOCALBIN)/setup-envtest
GOLANGCI_LINT = $(LOCALBIN)/golangci-lint

## Tool Versions
KUSTOMIZE_VERSION ?= v5.4.3
CONTROLLER_TOOLS_VERSION ?= v0.18.0
ENVTEST_VERSION ?= release-0.19
# Single lint pin: this one. pre-commit and CI both run `make lint` against it.
GOLANGCI_LINT_VERSION ?= v2.12.2

.PHONY: kustomize
kustomize: $(KUSTOMIZE) ## Download kustomize locally if necessary.
$(KUSTOMIZE): $(LOCALBIN)
	$(call go-install-tool,$(KUSTOMIZE),sigs.k8s.io/kustomize/kustomize/v5,$(KUSTOMIZE_VERSION))

.PHONY: controller-gen
controller-gen: $(CONTROLLER_GEN) ## Download controller-gen locally if necessary.
$(CONTROLLER_GEN): $(LOCALBIN)
	$(call go-install-tool,$(CONTROLLER_GEN),sigs.k8s.io/controller-tools/cmd/controller-gen,$(CONTROLLER_TOOLS_VERSION))

.PHONY: envtest
envtest: $(ENVTEST) ## Download setup-envtest locally if necessary.
$(ENVTEST): $(LOCALBIN)
	$(call go-install-tool,$(ENVTEST),sigs.k8s.io/controller-runtime/tools/setup-envtest,$(ENVTEST_VERSION))

.PHONY: golangci-lint
golangci-lint: $(GOLANGCI_LINT) ## Download golangci-lint locally if necessary.
$(GOLANGCI_LINT): $(LOCALBIN)
	$(call go-install-tool,$(GOLANGCI_LINT),github.com/golangci/golangci-lint/v2/cmd/golangci-lint,$(GOLANGCI_LINT_VERSION))

# go-install-tool will 'go install' any package with custom target and name of binary, if it doesn't exist
# $1 - target path with name of binary
# $2 - package url which can be installed
# $3 - specific version of package
define go-install-tool
@[ -f "$(1)-$(3)" ] || { \
set -e; \
package=$(2)@$(3) ;\
echo "Downloading $${package}" ;\
rm -f $(1) || true ;\
GOBIN=$(LOCALBIN) go install $${package} ;\
mv $(1) $(1)-$(3) ;\
} ;\
ln -sf $(1)-$(3) $(1)
endef

.PHONY: verify-generated
verify-generated: manifests generate ## Verify checked-in generated code and manifests are up to date.
	@# git status, not git diff: diff ignores a file the generator newly created, which is
	@# exactly what a forgotten `make manifests` after adding a field looks like.
	@if [ -n "$$(git status --porcelain -- api config)" ]; then \
		echo "ERROR: generated files are out of date. Run 'make manifests generate' and commit."; \
		git status --porcelain -- api config; \
		git --no-pager diff --stat -- api config; \
		exit 1; \
	fi
	@echo "generated files up to date"

# Coverage floors. These are ratchets: raise them when the measured value rises, never
# lower them to make a change pass. Per-package floors stop a strong package from
# averaging away a weak one, which is how the total drifted below the old single gate.
# There is deliberately no total floor: cmd/ and api/ have no statements worth covering,
# so a total mixes in packages whose coverage says nothing about the logic dirt cheap to
# measure and easy to move the wrong way.
COVERAGE_DIR ?= .coverage
COVERAGE_MIN_EXPORTER ?= 68.0
COVERAGE_MIN_CONTROLLER ?= 80.0

.PHONY: coverage-gate
coverage-gate: envtest ## Fail if coverage drops below the per-package floors.
	@mkdir -p $(COVERAGE_DIR)
	KUBEBUILDER_ASSETS="$(shell $(ENVTEST) use $(ENVTEST_K8S_VERSION) --bin-dir $(LOCALBIN) -p path)" \
		go test -race -count=1 -coverprofile=$(COVERAGE_DIR)/exporter.out ./internal/exporter/
	KUBEBUILDER_ASSETS="$(shell $(ENVTEST) use $(ENVTEST_K8S_VERSION) --bin-dir $(LOCALBIN) -p path)" \
		go test -race -count=1 -coverprofile=$(COVERAGE_DIR)/controller.out ./internal/controller/
	@set -e; \
	for spec in "exporter:$(COVERAGE_DIR)/exporter.out:$(COVERAGE_MIN_EXPORTER)" \
	            "controller:$(COVERAGE_DIR)/controller.out:$(COVERAGE_MIN_CONTROLLER)"; do \
	  pkg=$${spec%%:*}; rest=$${spec#*:}; profile=$${rest%%:*}; min=$${rest##*:}; \
	  go tool cover -func=$$profile | awk -v pkg="$$pkg" -v min="$$min" '\
	    /^total:/ { pct=$$NF; gsub(/%/,"",pct); \
	      if (pct+0 < min+0) { printf "FAIL: %s coverage %.1f%% < %.1f%%\n", pkg, pct, min; exit 1 } \
	      printf "OK: %s coverage %.1f%% (floor %.1f%%)\n", pkg, pct, min }'; \
	done
