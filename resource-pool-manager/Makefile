# Image URL to use all building/pushing image targets
IMG ?= controller:latest
ALERT_RECEIVER_IMG ?= rpm-alert-receiver:latest

# Get the currently used golang path
ifeq (,$(shell go env GOPATH))
GOPATH=$(shell echo $$HOME/go)
else
GOPATH=$(shell go env GOPATH)
endif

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

PRJ_IMAGE_BUILD_TOOL ?= buildah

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

# option for go test
PACKAGE_NAME := $(shell go list -m)
GOTEST_OPTS ?=
# GOTEST_TARGETS is packages to be tested, excluding cmd, api, db, and test packages
GOTEST_TARGETS ?= $(shell go list ./... \
	| grep -v $(PACKAGE_NAME)/api \
	| grep -v $(PACKAGE_NAME)/internal/db \
	| grep -v $(PACKAGE_NAME)/internal/protobuf \
	| grep -v $(PACKAGE_NAME)/internal/mock \
	| grep -v $(PACKAGE_NAME)/pkg/alertreceiver/common \
	| grep -v $(PACKAGE_NAME)/pkg/alertreceiver/testutils \
	| grep -v -e "$(PACKAGE_NAME)/pkg/alertreceiver$$" \
	| grep -v $(PACKAGE_NAME)/test \
	)
# GOTEST_COVERS is packages to be included in coverage, excluding cmd, api, db, and test packages
GOTEST_COVERS ?= $(shell go list ./... \
	| grep -v $(PACKAGE_NAME)/api \
	| grep -v $(PACKAGE_NAME)/internal/db \
	| grep -v $(PACKAGE_NAME)/internal/protobuf \
	| grep -v $(PACKAGE_NAME)/internal/mock \
	| grep -v $(PACKAGE_NAME)/pkg/alertreceiver/testutils \
	| grep -v $(PACKAGE_NAME)/test \
	| tr '\n' ',' \
	| sed -e 's/,$$//' \
	)
.PHONY: test
test: manifests generate fmt vet setup-envtest ## Run tests.
	@echo ""
	KUBEBUILDER_ASSETS="$(shell $(ENVTEST) use $(ENVTEST_K8S_VERSION) --bin-dir $(LOCALBIN) -p path)" \
		go test $(GOTEST_TARGETS) \
		-coverpkg="$(GOTEST_COVERS)" \
		-coverprofile cover.out $(GOTEST_OPTS)
	go tool cover -html=cover.out -o coverage.html

# TODO(user): To use a different vendor for e2e tests, modify the setup under 'tests/e2e'.
# The default setup assumes Kind is pre-installed and builds/loads the Manager Docker image locally.
# CertManager is installed by default; skip with:
# - CERT_MANAGER_INSTALL_SKIP=true
.PHONY: test-e2e
test-e2e: manifests generate fmt vet ## Run the e2e tests. Expected an isolated environment using Kind.
	@command -v $(KIND) >/dev/null 2>&1 || { \
		echo "Kind is not installed. Please install Kind manually."; \
		exit 1; \
	}
	@$(KIND) get clusters | grep -q 'kind' || { \
		echo "No Kind cluster is running. Please start a Kind cluster before running the e2e tests."; \
		exit 1; \
	}
	go test ./test/e2e/ -v -ginkgo.v

GOLINT_OPT_MAX_ISSUES ?= 0
GOLINT_OPT_MAX_SAME_ISSUES ?= 0
GOLINT_OPTS ?= --max-issues-per-linter=$(GOLINT_OPT_MAX_ISSUES) --max-same-issues=$(GOLINT_OPT_MAX_SAME_ISSUES)
.PHONY: lint
lint: golangci-lint ## Run golangci-lint linter
	$(GOLANGCI_LINT) run $(GOLINT_OPTS)

.PHONY: lint-fix
lint-fix: golangci-lint ## Run golangci-lint linter and perform fixes
	$(GOLANGCI_LINT) run --fix

.PHONY: lint-config
lint-config: golangci-lint ## Verify golangci-lint linter configuration
	$(GOLANGCI_LINT) config verify

##@ Build

.PHONY: build
build: manifests generate fmt vet ## Build manager binary.
	go build -o bin/manager cmd/controller/main.go

.PHONY: run
run: manifests generate fmt vet ## Run a controller from your host.
	go run ./cmd/controller/main.go

# If you wish to build the manager image targeting other platforms you can use the --platform flag.
# (i.e. docker build --platform linux/arm64). However, you must enable docker buildKit for it.
# More info: https://docs.docker.com/develop/develop-images/build_enhancements/
.PHONY: docker-build
docker-build: docker-build-manager docker-build-alert-receiver ## Build docker images with the manager and alert-receiver.
docker-build-manager: ## Build docker image with the manager.
	$(CONTAINER_TOOL) build -t ${IMG} -f $(CURDIR)/Dockerfile ..

docker-build-alert-receiver: ## Build docker image with the alert-receiver.
	$(CONTAINER_TOOL) build -t ${ALERT_RECEIVER_IMG} -f $(CURDIR)/Dockerfile.alert-receiver ..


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
	- $(CONTAINER_TOOL) buildx create --name resource-pool-manager-builder
	$(CONTAINER_TOOL) buildx use resource-pool-manager-builder
	- $(CONTAINER_TOOL) buildx build --push --platform=$(PLATFORMS) --tag ${IMG} -f Dockerfile.cross .
	- $(CONTAINER_TOOL) buildx rm resource-pool-manager-builder
	rm Dockerfile.cross

.PHONY: buildah-build
buildah-build: buildah-build-manager buildah-build-alert-receiver ## Build buildah image with the manager.
buildah-build-manager: ## Build buildah image with the manager.
	$(PRJ_IMAGE_BUILD_TOOL) bud -t ${IMG} -f $(CURDIR)/Dockerfile ..

buildah-build-alert-receiver: ## Build buildah image with the alert-receiver.
	$(PRJ_IMAGE_BUILD_TOOL) bud -t ${ALERT_RECEIVER_IMG} -f $(CURDIR)/Dockerfile.alert-receiver ..

.PHONY: buildah-push
buildah-push: ## Push image with the manager.
	$(PRJ_IMAGE_BUILD_TOOL) push ${IMG}

.PHONY: build-installer
build-installer: manifests generate kustomize ## Generate a consolidated YAML with CRDs and deployment.
	mkdir -p dist
	cd config/manager && $(KUSTOMIZE) edit set image controller=${IMG}
	@if [[ "$${BUILD_INSTALLER_INCLUDE_ALERT_RECEIVER}" == "true" ]]; then \
		cd config/alert-receiver/receiver && $(KUSTOMIZE) edit set image alert-receiver=${ALERT_RECEIVER_IMG}; \
	fi
	$(KUSTOMIZE) build $${BUILD_INSTALLER_KUSTOMIZE_PATH:-config/default} > dist/install.yaml

.PHONY: build-installer-alert-receiver
build-installer-alert-receiver: manifests generate kustomize ## Generate a consolidated YAML with CRDs and deployment (with alert-receiver overlay).
	BUILD_INSTALLER_INCLUDE_ALERT_RECEIVER=true BUILD_INSTALLER_KUSTOMIZE_PATH=config/overlays/alert-receiver $(MAKE) build-installer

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
deploy: manifests kustomize ## Deploy controller to the K8s cluster specified in ~/.kube/config.
	cd config/manager && $(KUSTOMIZE) edit set image controller=${IMG}
	$(KUSTOMIZE) build config/default | $(KUBECTL) apply -f -

.PHONY: undeploy
undeploy: kustomize ## Undeploy controller from the K8s cluster specified in ~/.kube/config. Call with ignore-not-found=true to ignore resource not found errors during deletion.
	$(KUSTOMIZE) build config/default | $(KUBECTL) delete --ignore-not-found=$(ignore-not-found) -f -

.PHONY: deploy-with-alert-receiver
deploy-with-alert-receiver: manifests kustomize ## Deploy controller with alert-receiver to the K8s cluster specified in ~/.kube/config.
	cd config/manager && $(KUSTOMIZE) edit set image controller=${IMG}
	cd config/alert-receiver/receiver && $(KUSTOMIZE) edit set image alert-receiver=${ALERT_RECEIVER_IMG}
	$(KUSTOMIZE) build config/overlays/alert-receiver | $(KUBECTL) apply -f -

.PHONY: undeploy-with-alert-receiver
undeploy-with-alert-receiver: kustomize ## Undeploy controller with alert-receiver from the K8s cluster specified in ~/.kube/config. Call with ignore-not-found=true to ignore resource not found errors during deletion.
	$(KUSTOMIZE) build config/overlays/alert-receiver | $(KUBECTL) delete --ignore-not-found=$(ignore-not-found) -f -

##@ Dependencies

## Location to install dependencies to
LOCALBIN ?= $(shell pwd)/bin
$(LOCALBIN):
	mkdir -p $(LOCALBIN)

## Tool Binaries
KUBECTL ?= kubectl
KIND ?= kind
KUSTOMIZE ?= $(LOCALBIN)/kustomize
CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen
ENVTEST ?= $(LOCALBIN)/setup-envtest
GOLANGCI_LINT = $(LOCALBIN)/golangci-lint
MOCKGEN := $(LOCALBIN)/mockgen

## Tool Versions
KUSTOMIZE_VERSION ?= v5.6.0
CONTROLLER_TOOLS_VERSION ?= v0.17.2
#ENVTEST_VERSION is the version of controller-runtime release branch to fetch the envtest setup script (i.e. release-0.20)
ENVTEST_VERSION ?= $(shell go list -m -f "{{ .Version }}" sigs.k8s.io/controller-runtime | awk -F'[v.]' '{printf "release-%d.%d", $$2, $$3}')
#ENVTEST_K8S_VERSION is the version of Kubernetes to use for setting up ENVTEST binaries (i.e. 1.31)
ENVTEST_K8S_VERSION ?= $(shell go list -m -f "{{ .Version }}" k8s.io/api | awk -F'[v.]' '{printf "1.%d", $$3}')
GOLANGCI_LINT_VERSION ?= v2.1.2
MOCKGEN_VERSION ?= v0.6.0

.PHONY: kustomize
kustomize: $(KUSTOMIZE) ## Download kustomize locally if necessary.
$(KUSTOMIZE): $(LOCALBIN)
	$(call go-install-tool,$(KUSTOMIZE),sigs.k8s.io/kustomize/kustomize/v5,$(KUSTOMIZE_VERSION))

.PHONY: controller-gen
controller-gen: $(CONTROLLER_GEN) ## Download controller-gen locally if necessary.
$(CONTROLLER_GEN): $(LOCALBIN)
	$(call go-install-tool,$(CONTROLLER_GEN),sigs.k8s.io/controller-tools/cmd/controller-gen,$(CONTROLLER_TOOLS_VERSION))

.PHONY: setup-envtest
setup-envtest: envtest ## Download the binaries required for ENVTEST in the local bin directory.
	@echo "Setting up envtest binaries for Kubernetes version $(ENVTEST_K8S_VERSION)..."
	@$(ENVTEST) use $(ENVTEST_K8S_VERSION) --bin-dir $(LOCALBIN) -p path || { \
		echo "Error: Failed to set up envtest binaries for version $(ENVTEST_K8S_VERSION)."; \
		exit 1; \
	}

.PHONY: envtest
envtest: $(ENVTEST) ## Download setup-envtest locally if necessary.
$(ENVTEST): $(LOCALBIN)
	$(call go-install-tool,$(ENVTEST),sigs.k8s.io/controller-runtime/tools/setup-envtest,$(ENVTEST_VERSION))

.PHONY: golangci-lint
golangci-lint: $(GOLANGCI_LINT) ## Download golangci-lint locally if necessary.
$(GOLANGCI_LINT): $(LOCALBIN)
	$(call go-install-tool,$(GOLANGCI_LINT),github.com/golangci/golangci-lint/v2/cmd/golangci-lint,$(GOLANGCI_LINT_VERSION))

.PHONY: mockgen-bin
mockgen-bin: $(MOCKGEN) ## Download mockgen locally if necessary.
$(MOCKGEN): $(LOCALBIN)
	$(call go-install-tool,$(MOCKGEN),go.uber.org/mock/mockgen,$(MOCKGEN_VERSION))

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


##@ External Packages

## Location to install exeternal packages to
PROTO_PKGS ?= internal/protobuf
PROTO_PKGS_CDI ?= $(PROTO_PKGS)/cdi
PROTO_PKGS_MAAS ?= $(PROTO_PKGS)/maas
PROTO_PKGS_NETWORK ?= $(PROTO_PKGS)/network
PROTO_PKGS_COMMON ?= $(PROTO_PKGS)/common
$(PROTO_PKGS_CDI) $(PROTO_PKGS_MAAS) $(PROTO_PKGS_NETWORK) $(PROTO_PKGS_COMMON):
	@mkdir -p $(@)
$(PROTO_PKGS_CDI)/mock $(PROTO_PKGS_MAAS)/mock $(PROTO_PKGS_NETWORK)/mock:
	@mkdir -p $(@)
PROTO_PKGS_FILES_BODY := interface.pb.go interface.pb.validate.go interface_grpc.pb.go
PROTO_PKGS_FILES_CDI := $(addprefix $(PROTO_PKGS_CDI)/cdi_,$(PROTO_PKGS_FILES_BODY))
PROTO_PKGS_FILES_MAAS := $(addprefix $(PROTO_PKGS_MAAS)/maas_,$(PROTO_PKGS_FILES_BODY))
PROTO_PKGS_FILES_NETWORK := $(addprefix $(PROTO_PKGS_NETWORK)/network_,$(PROTO_PKGS_FILES_BODY))
PROTO_PKGS_FILES_BODY_COMMON := interface.pb.go
PROTO_PKGS_FILES_COMMON := $(addprefix $(PROTO_PKGS_COMMON)/common_,$(PROTO_PKGS_FILES_BODY_COMMON))

.PHONY: gen-protobuf
gen-protobuf: mockgen-bin gen-protobuf-cdi gen-protobuf-maas gen-protobuf-network gen-protobuf-common ## Generate go files from .proto file.

gen-protobuf-cdi: gen-protobuf-cdi-install gen-protobuf-cdi-mock
gen-protobuf-maas: gen-protobuf-maas-install gen-protobuf-maas-mock
gen-protobuf-network: gen-protobuf-network-install gen-protobuf-network-mock
gen-protobuf-common: gen-protobuf-common-install
gen-protobuf-cdi-install: install-protoc-plugins $(PROTO_PKGS_FILES_CDI)
gen-protobuf-maas-install: install-protoc-plugins $(PROTO_PKGS_FILES_MAAS)
gen-protobuf-network-install: install-protoc-plugins $(PROTO_PKGS_FILES_NETWORK)
gen-protobuf-common-install: install-protoc-plugins $(PROTO_PKGS_FILES_COMMON)

gen-protobuf-cdi-mock: $(PROTO_PKGS_CDI)/mock/mock.go
gen-protobuf-maas-mock: $(PROTO_PKGS_MAAS)/mock/mock.go
gen-protobuf-network-mock: $(PROTO_PKGS_NETWORK)/mock/mock.go

$(PROTO_PKGS_CDI)/cdi_interface.pb.go \
$(PROTO_PKGS_CDI)/cdi_interface.pb.validate.go \
$(PROTO_PKGS_CDI)/cdi_interface_grpc.pb.go: $(PROTO_PKGS_CDI)/cdi_interface.proto
	@echo "Generating go files from CDI protobuf file"
	@protoc \
		--proto_path=$(PROTO_PKGS_CDI) \
		--proto_path=$(PROTO_PKGS_COMMON) \
		--proto_path=$(GOPATH)/pkg/mod/github.com/envoyproxy/protoc-gen-validate@v1.2.1/ \
		--go_out=$(PROTO_PKGS_CDI) \
		--go_opt=paths=source_relative \
		--go-grpc_out=$(PROTO_PKGS_CDI) \
		--go-grpc_opt=paths=source_relative \
		--validate_out=$(PROTO_PKGS_CDI) \
		--validate_opt=paths=source_relative,lang=go \
		$<

$(PROTO_PKGS_MAAS)/maas_interface.pb.go \
$(PROTO_PKGS_MAAS)/maas_interface.pb.validate.go \
$(PROTO_PKGS_MAAS)/maas_interface_grpc.pb.go: $(PROTO_PKGS_MAAS)/maas_interface.proto
	@echo "Generating go files from MAAS protobuf file"
	@protoc \
		--proto_path=$(PROTO_PKGS_MAAS) \
		--proto_path=$(PROTO_PKGS_COMMON) \
		--proto_path=$(GOPATH)/pkg/mod/github.com/envoyproxy/protoc-gen-validate@v1.2.1/ \
		--go_out=$(PROTO_PKGS_MAAS) \
		--go_opt=paths=source_relative \
		--go-grpc_out=$(PROTO_PKGS_MAAS) \
		--go-grpc_opt=paths=source_relative \
		--validate_out=$(PROTO_PKGS_MAAS) \
		--validate_opt=paths=source_relative,lang=go \
		$<

$(PROTO_PKGS_NETWORK)/network_interface.pb.go \
$(PROTO_PKGS_NETWORK)/network_interface.pb.validate.go \
$(PROTO_PKGS_NETWORK)/network_interface_grpc.pb.go: $(PROTO_PKGS_NETWORK)/network_interface.proto
	@echo "Generating go files from NETWORK protobuf file"
	@protoc \
		--proto_path=$(PROTO_PKGS_NETWORK) \
		--proto_path=$(PROTO_PKGS_COMMON) \
		--proto_path=$(GOPATH)/pkg/mod/github.com/envoyproxy/protoc-gen-validate@v1.2.1/ \
		--go_out=$(PROTO_PKGS_NETWORK) \
		--go_opt=paths=source_relative \
		--go-grpc_out=$(PROTO_PKGS_NETWORK) \
		--go-grpc_opt=paths=source_relative \
		--validate_out=$(PROTO_PKGS_NETWORK) \
		--validate_opt=paths=source_relative,lang=go \
		$<

$(PROTO_PKGS_COMMON)/common_interface.pb.go: $(PROTO_PKGS_COMMON)/common_interface.proto
	@echo "Generating go files from COMMON protobuf file"
	@protoc \
		--proto_path=$(PROTO_PKGS_COMMON) \
		--proto_path=$(GOPATH)/pkg/mod/github.com/envoyproxy/protoc-gen-validate@v1.2.1/ \
		--go_out=$(PROTO_PKGS_COMMON) \
		--go_opt=paths=source_relative \
		--go-grpc_out=$(PROTO_PKGS_COMMON) \
		--go-grpc_opt=paths=source_relative \
		$<

$(PROTO_PKGS_CDI)/mock/mock.go: $(PROTO_PKGS_CDI)/cdi_interface_grpc.pb.go | $(PROTO_PKGS_CDI)/mock
	@echo "Generating CDI mock files from generated Go files..."
	@$(MOCKGEN) -source $< -destination $@

$(PROTO_PKGS_MAAS)/mock/mock.go: $(PROTO_PKGS_MAAS)/maas_interface_grpc.pb.go | $(PROTO_PKGS_MAAS)/mock
	@echo "Generating MAAS mock files from generated Go files..."
	@$(MOCKGEN) -source $< -destination $@

$(PROTO_PKGS_NETWORK)/mock/mock.go: $(PROTO_PKGS_NETWORK)/network_interface_grpc.pb.go | $(PROTO_PKGS_NETWORK)/mock
	@echo "Generating NETWORK mock files from generated Go files..."
	@$(MOCKGEN) -source $< -destination $@

install-protoc-plugins:
	@echo "Installing protoc plugins..."
	@go install github.com/envoyproxy/protoc-gen-validate@latest
	@go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
	@go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

# Download protobuf files from external repositories
# URL of the protobuf file to be downloaded
PROTO_REPO_URL ?= https://raw.githubusercontent.com/compsysg/dci_physical_infrastructure

# Change branch if needed
PROTO_BRANCH_CDI ?= develop
PROTO_PATH_CDI ?= cdi/api/proto/cdi_interface.proto
PROTO_URL_CDI = $(PROTO_REPO_URL)/$(PROTO_BRANCH_CDI)/$(PROTO_PATH_CDI)

PROTO_BRANCH_MAAS ?= develop
PROTO_PATH_MAAS ?= maas/api/proto/maas_interface.proto
PROTO_URL_MAAS = $(PROTO_REPO_URL)/$(PROTO_BRANCH_MAAS)/$(PROTO_PATH_MAAS)

PROTO_BRANCH_NETWORK ?= develop
PROTO_PATH_NETWORK ?= network/api/proto/network_interface.proto
PROTO_URL_NETWORK = $(PROTO_REPO_URL)/$(PROTO_BRANCH_NETWORK)/$(PROTO_PATH_NETWORK)

PROTO_BRANCH_COMMON ?= develop
PROTO_PATH_COMMON ?= common/api/proto/common_interface.proto
PROTO_URL_COMMON = $(PROTO_REPO_URL)/$(PROTO_BRANCH_COMMON)/$(PROTO_PATH_COMMON)

# TODO: set your GitHub token with repo access permission
TOKEN ?= 

.PHONY: download-protobuf
download-protobuf: |$(PROTO_PKGS_CDI) $(PROTO_PKGS_MAAS) $(PROTO_PKGS_NETWORK) $(PROTO_PKGS_COMMON) ## Download protobuf files from external repositories. This requires a GitHub token with repo access permission via variable `TOKEN`.
	@echo "Downloading protobuf files from external repositories..."
	@$(call gen-protobuf-pkg-download,cdi,$(PROTO_PKGS_CDI),$(PROTO_URL_CDI))
	@$(call gen-protobuf-pkg-download,maas,$(PROTO_PKGS_MAAS),$(PROTO_URL_MAAS))
	@$(call gen-protobuf-pkg-download,network,$(PROTO_PKGS_NETWORK),$(PROTO_URL_NETWORK))
	@$(call gen-protobuf-pkg-download,common,$(PROTO_PKGS_COMMON),$(PROTO_URL_COMMON))

# gen-protobuf-pkg-download will download protobuf file from external repository,
# and modify the go_package option and import paths in the protobuf file to make it compatible with our project structure.
# $1 - package name
# $2 - directory to download protobuf file
# $3 - URL of the protobuf file to be downloaded
define gen-protobuf-pkg-download
set -e; \
echo "Removing existing files in $(2)..."; \
find $(2) -type f -delete || true; \
echo "Downloading protobuf file from $(3)..."; \
if [ -z "$(TOKEN)" ]; then \
	echo "TOKEN is not set. Trying anonymous download..."; \
	echo "wget $(3) -O $(2)/$(1)_interface.proto"; \
	wget $(3) -O $(2)/$(1)_interface.proto; \
else \
	echo "wget --header=\"Authorization: Bearer <TOKEN>\" $(3) -O $(2)/$(1)_interface.proto"; \
	wget --header="Authorization: Bearer $(TOKEN)" $(3) -O $(2)/$(1)_interface.proto; \
fi; \
echo "Modifying go_package option in the protobuf file..."; \
sed $(2)/$(1)_interface.proto \
	-i \
	-e "s,^option go_package = .*,option go_package = \"$(PACKAGE_NAME)/$(2);proto$(1)\";," \
	-e "s,common/api/proto/,," ;
endef

clean-gen-protobuf: ## Clean up generated protobuf go files and proto files.
	@echo "Cleaning up generated protobuf files in $(PROTO_PKGS)..."
	@find $(PROTO_PKGS) -type f -name '*.go' -delete
	@find $(PROTO_PKGS) -type d -name 'mock' -delete
clean-gen-protobuf-all: clean-gen-protobuf ## Clean up all protobuf files including downloaded .proto files.
	@echo "Cleaning up all protobuf files in $(PROTO_PKGS)..."
	@find $(PROTO_PKGS) -type f -name '*.proto' -delete
	@find $(PROTO_PKGS_CDI) -type d -delete
	@find $(PROTO_PKGS_MAAS) -type d -delete
	@find $(PROTO_PKGS_NETWORK) -type d -delete
	@find $(PROTO_PKGS_COMMON) -type d -delete

## database code generation
DCI_MANAGER_TOP_DIR ?= $(shell cd ..;pwd)
DATABASE_INIT_YAML_PATH := $(DCI_MANAGER_TOP_DIR)/others/configuration-management-database/database-cluster/database-init.yaml
GEN_DB_CONTAINER_IMAGE ?= postgres:latest
GEN_DB_CONTAINER_NAME ?= resource-pool-manager-gen-db
GEN_DB_CONTAINER_PORT ?= 50000
GEN_DB_CONTAINER_PORT_FORWARD := $(GEN_DB_CONTAINER_PORT):5432
GEN_DB_POSTGRES_PASSWORD ?= resource-pool-manager-gen-code
GEN_DB_DIR := internal/db
GEN_DB_GEN_DIR := $(GEN_DB_DIR)/gen
GEN_DB_SQL_FILE_PATH := $(GEN_DB_GEN_DIR)/create-tables.sql

.PHONY: gen-database
gen-database: $(GEN_DB_SQL_FILE_PATH) $(GEN_DB_GEN_DIR)/main.go ## Run PostgreSQL database in a Docker container and generate database files.
	@echo "Starting PostgreSQL database in a Docker container($(GEN_DB_CONTAINER_NAME))..."
	@docker run \
        --name $(GEN_DB_CONTAINER_NAME) \
        -e POSTGRES_PASSWORD=$(GEN_DB_POSTGRES_PASSWORD) \
        -p $(GEN_DB_CONTAINER_PORT_FORWARD) \
        -d \
        $(GEN_DB_CONTAINER_IMAGE)
	@echo "Waiting for PostgreSQL database to be ready (sleeping for 5 seconds)..."
	@sleep 5
	@echo "Inserting SQL file to the database..."
	@docker exec \
		-i $(GEN_DB_CONTAINER_NAME) \
		psql -U postgres -d postgres < $(GEN_DB_SQL_FILE_PATH)
	@echo "Generating database code files..."
	@cd $(GEN_DB_GEN_DIR) && go run main.go --port $(GEN_DB_CONTAINER_PORT) --password $(GEN_DB_POSTGRES_PASSWORD)
	@echo "Stopping and removing PostgreSQL database container..."
	@docker stop $(GEN_DB_CONTAINER_NAME)
	@docker rm $(GEN_DB_CONTAINER_NAME)

$(GEN_DB_SQL_FILE_PATH): $(DATABASE_INIT_YAML_PATH)
	@echo "Generating database files from $<..."
	@yq '.data."create-tables.sql"' $< > $@

clean-gen-database: ## Clean up generated database files.
	@echo "Cleaning up generated database files in $(GEN_DB_DIR)..."
	@find $(GEN_DB_DIR)/model -type f \( -name '*.gen.go' -o -name 'gen.go' \) -delete
	@find $(GEN_DB_DIR)/query -type f \( -name '*.gen.go' -o -name 'gen.go' \) -delete


MOCK_DIR := internal/mock
$(MOCK_DIR): 
	mkdir -p $(MOCK_DIR)
MOCK_FILE_CLIENT := $(MOCK_DIR)/client.go
MOCK_FILE_MANAGER := $(MOCK_DIR)/manager.go
MOCK_FILES := $(MOCK_FILE_CLIENT) $(MOCK_FILE_MANAGER) 
.PHONY: mockgen
mockgen: mockgen-bin $(MOCK_FILES) ## Generate mock interfaces for unit tests.
$(MOCK_FILE_CLIENT): | $(MOCK_DIR)
	@echo "Generating mock for controller-runtime Client and SubResourceWriter interfaces..."
	@$(MOCKGEN) -destination=$@ -package=mock \
		sigs.k8s.io/controller-runtime/pkg/client Client,SubResourceWriter
$(MOCK_FILE_MANAGER): | $(MOCK_DIR)
	@echo "Generating mock for controller-runtime Manager interface..."
	@$(MOCKGEN) -destination=$@ -package=mock \
		sigs.k8s.io/controller-runtime/pkg/manager Manager

.PHONY: mockgen-clean
mockgen-clean: ## Clean up generated mock files.
	@rm -f $(MOCK_FILES)
	@rmdir --ignore-fail-on-non-empty $(MOCK_DIR)

## create helm chart to dist/chart
PATH_CREATE_HELM_SCRIPT ?= $(shell pwd)/helm/create-helm.sh
.PHONY: helmchart
helmchart: $(PATH_CREATE_HELM_SCRIPT)
	$<

HELM_VERSION ?= v3.17.0
HELM_RELEASE_NAME ?= resource-pool-manager
HELM_RELEASE_NAMESPACE ?= resource-pool-manager-system

.PHONY: install-helm
install-helm: ## Install Helm locally if needed.
	@command -v helm >/dev/null 2>&1 || (curl -fsSL https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-3 | DESIRED_VERSION=$(HELM_VERSION) bash)

.PHONY: helm-deploy
helm-deploy: helmchart ## Deploy chart to the current Kubernetes cluster.
	helm upgrade --install $(HELM_RELEASE_NAME) ./dist/chart --create-namespace --namespace $(HELM_RELEASE_NAMESPACE)

.PHONY: helm-status
helm-status: ## Show Helm release status.
	helm status $(HELM_RELEASE_NAME) --namespace $(HELM_RELEASE_NAMESPACE)
