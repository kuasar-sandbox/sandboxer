# sandboxer — microVM sandbox lifecycle engine.
#
#   sandbox-ctl     host control plane (run / snapshot / exec / config / info)
#   cloud-hypervisor patched host VMM
#
# `make build` produces host binaries. Guest PID 1 and the guest ABI are
# maintained and delivered by guest-runtime.

SHELL := /bin/bash

.PHONY: all build sandbox-ctl cloud-hypervisor native-deps test vet bench e2e-usage-probe e2e-lifecycle-probe e2e-cgroup-fork-probe e2e-artifact-ref e2e-launch-recovery e2e-dirty-memory e2e-dirty-memory-guest e2e-memorycompare e2e-memorybaseline test-e2e-scripts release test-release clean help

# ---------------------------------------------------------------------------
# Architecture selection (identical block across all kuasar-sandbox repos)
# ---------------------------------------------------------------------------
HOST_ARCH   := $(shell uname -m)
TARGET_ARCH ?= $(HOST_ARCH)
ifeq ($(TARGET_ARCH),amd64)
  override TARGET_ARCH := x86_64
endif
ifeq ($(TARGET_ARCH),arm64)
  override TARGET_ARCH := aarch64
endif
ifeq ($(TARGET_ARCH),x86_64)
  GO_ARCH := amd64
else ifeq ($(TARGET_ARCH),aarch64)
  GO_ARCH := arm64
else
  $(error unsupported TARGET_ARCH=$(TARGET_ARCH); supported: x86_64, aarch64)
endif

# ---------------------------------------------------------------------------
# Build settings
# ---------------------------------------------------------------------------
GO             := go
GO_BUILD_FLAGS := -trimpath
# Version is explicitly supplied by release builds; ordinary builds are dev.
BUILD_VERSION ?= dev
VERSION_TAG := $(shell git tag --points-at HEAD --list 'v[0-9]*' --sort=refname 2>/dev/null | \
	grep -E '^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-preview\.[0-9]{8}(\.[1-9][0-9]*)?)?$$' | \
	awk -v preferred="$(BUILD_VERSION)" 'NR == 1 { first = $$0 } $$0 == preferred { exact = $$0 } END { print (exact != "" ? exact : first) }')
VERSION_LDFLAGS := -X github.com/kuasar-sandbox/sandboxer/internal/version.releaseVersion=$(BUILD_VERSION) -X github.com/kuasar-sandbox/sandboxer/internal/version.gitTag=$(VERSION_TAG)
BINDIR         := bin/$(TARGET_ARCH)
BUILD_DIR      := build/$(TARGET_ARCH)
E2E_FIXTURE_DIR ?= $(abspath build/e2e-tools/$(TARGET_ARCH))

# Honor an explicitly provided compiler; otherwise choose the target toolchain.
E2E_PROBE_CC := $(CC)
ifeq ($(origin CC),default)
  ifneq ($(HOST_ARCH),$(TARGET_ARCH))
    ifeq ($(TARGET_ARCH),aarch64)
      E2E_PROBE_CC := aarch64-linux-gnu-gcc
    else
      E2E_PROBE_CC := x86_64-linux-gnu-gcc
    endif
  endif
endif

define link_bin
@if [ "$(HOST_ARCH)" = "$(TARGET_ARCH)" ]; then \
   mkdir -p bin && ln -sfn $(TARGET_ARCH)/$(1) bin/$(1); \
 fi
endef

# ---------------------------------------------------------------------------
# Targets
# ---------------------------------------------------------------------------
all: build

build: sandbox-ctl cloud-hypervisor

sandbox-ctl:
	@mkdir -p "$(BINDIR)"
	GOOS=linux GOARCH=$(GO_ARCH) CGO_ENABLED=0 GO="$(GO)" ./scripts/with-cli-workspace.sh ./scripts/build-cli.sh '$(VERSION_LDFLAGS)' $(GO_BUILD_FLAGS) -o "$(BINDIR)/sandbox-ctl"
	$(call link_bin,sandbox-ctl)

native-deps:
	$(MAKE) -C native-deps build TARGET_ARCH=$(TARGET_ARCH)

cloud-hypervisor:
	$(MAKE) -C native-deps cloud-hypervisor TARGET_ARCH=$(TARGET_ARCH) BINDIR="bin/$(TARGET_ARCH)"
	@mkdir -p "$(BINDIR)"
	cp -f native-deps/bin/$(TARGET_ARCH)/cloud-hypervisor "$(BINDIR)/cloud-hypervisor"
	$(call link_bin,cloud-hypervisor)

test: test-e2e-scripts
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test-environment-rust.py
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test-cloud-hypervisor-retry.py
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test-environment-tools.py
	CGO_ENABLED=0 GO="$(GO)" ./scripts/with-cli-workspace.sh $(GO) test ./... ./cmd/sandbox-ctl/...

vet:
	CGO_ENABLED=0 GO="$(GO)" ./scripts/with-cli-workspace.sh $(GO) vet ./... ./cmd/sandbox-ctl/...

clean:
	rm -rf bin build
	$(MAKE) -C native-deps clean

# Sandbox lifecycle E2E is maintained here, next to the implementation. It uses
# an assembled platform BIN because boot/restore cases need artifacts built by
# accelerator and guest-runtime as well as sandboxer.
bench:
	CGO_ENABLED=0 $(GO) test -bench=. -benchmem -run=^$$ ./...

e2e-usage-probe:
	@mkdir -p "$(E2E_FIXTURE_DIR)"
	GOOS=linux GOARCH=$(GO_ARCH) CGO_ENABLED=0 $(GO) build $(GO_BUILD_FLAGS) \
		-o "$(E2E_FIXTURE_DIR)/usage-probe" test/fixtures/usageprobe/main.go

e2e-lifecycle-probe:
	@mkdir -p "$(E2E_FIXTURE_DIR)"
	GOOS=linux GOARCH=$(GO_ARCH) CGO_ENABLED=0 $(GO) build $(GO_BUILD_FLAGS) \
		-o "$(E2E_FIXTURE_DIR)/lifecycle-probe" ./test/fixtures/lifecycleprobe

e2e-artifact-ref:
	@mkdir -p "$(E2E_FIXTURE_DIR)"
	GOOS=linux GOARCH=$(GO_ARCH) CGO_ENABLED=0 $(GO) build $(GO_BUILD_FLAGS) \
		-o "$(E2E_FIXTURE_DIR)/artifact-ref" ./test/fixtures/artifactref

e2e-launch-recovery:
	@mkdir -p "$(E2E_FIXTURE_DIR)"
	GOOS=linux GOARCH=$(GO_ARCH) CGO_ENABLED=0 $(GO) build $(GO_BUILD_FLAGS) \
		-o "$(E2E_FIXTURE_DIR)/launch-recovery" ./test/fixtures/launchrecovery

.PHONY: e2e-live-bind
e2e-live-bind:
	@mkdir -p "$(E2E_FIXTURE_DIR)"
	GOOS=linux GOARCH=$(GO_ARCH) CGO_ENABLED=0 $(GO) build $(GO_BUILD_FLAGS) \
		-o "$(E2E_FIXTURE_DIR)/live-bind" ./test/fixtures/livebind

e2e-dirty-memory: e2e-dirty-memory-guest e2e-memorycompare e2e-memorybaseline

e2e-dirty-memory-guest:
	@mkdir -p "$(E2E_FIXTURE_DIR)"
	GOOS=linux GOARCH=$(GO_ARCH) CGO_ENABLED=0 $(GO) build $(GO_BUILD_FLAGS) -o "$(E2E_FIXTURE_DIR)/dirty-memory-guest" ./test/fixtures/dirtymemory

e2e-memorycompare:
	@mkdir -p "$(E2E_FIXTURE_DIR)"
	GOOS=linux GOARCH=$(GO_ARCH) CGO_ENABLED=0 $(GO) build $(GO_BUILD_FLAGS) -o "$(E2E_FIXTURE_DIR)/memorycompare" ./test/fixtures/memorycompare

e2e-memorybaseline:
	@mkdir -p "$(E2E_FIXTURE_DIR)"
	GOOS=linux GOARCH=$(GO_ARCH) CGO_ENABLED=0 $(GO) build $(GO_BUILD_FLAGS) -o "$(E2E_FIXTURE_DIR)/memorybaseline" ./test/fixtures/memorybaseline

# The cgroup-control E2E must fork before libc or a language runtime starts in
# order to detect Start->cgroup.procs races. Build that tiny libc-free probe in
# the source-build stage; product E2E only consumes the prepared binary.
e2e-cgroup-fork-probe:
	@mkdir -p "$(E2E_FIXTURE_DIR)"
	$(E2E_PROBE_CC) -nostdlib -static -fno-stack-protector -fno-builtin -ffreestanding \
		-fno-pie -no-pie -Wl,--build-id=none \
		-o "$(E2E_FIXTURE_DIR)/cgroup-fork-probe" test/fixtures/cgroup_fork_probe.c
	python3 -c 'import struct,sys; h=open(sys.argv[1],"rb").read(64); assert h[:7]==b"\x7fELF\x02\x01\x01" and struct.unpack_from("<H",h,18)[0]=={"x86_64":62,"aarch64":183}[sys.argv[2]], "cgroup probe compiler produced the wrong target architecture"' "$(E2E_FIXTURE_DIR)/cgroup-fork-probe" "$(TARGET_ARCH)"

test-e2e-scripts:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test-selected-helpers.py
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_e2e_cache_startup.py
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_e2e_case_timing.py
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_e2e_dirty_memory.py
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_e2e_path_id.py
	PYTHONDONTWRITEBYTECODE=1 python3 test/source/cgroup_fork_probe_test.py
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test-environment-go-privilege.py
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_e2e_upload_restore_tick.py
	PYTHONDONTWRITEBYTECODE=1 python3 test/e2e/lib/test_runtime_variant.py
	PYTHONDONTWRITEBYTECODE=1 python3 test/e2e/lib/test_checkpoint_tar.py
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_e2e_live_proxy.py
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_e2e_disks_restore.py
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_e2e_encrypted_diff.py
	BIN="$(abspath $(BINDIR))" PYTHONDONTWRITEBYTECODE=1 python3 test/source/usage_harness_test.py

VERSION ?= v0.1.0
KUASAR_PLATFORM_DIR ?= ../kuasar-sandbox
# Explicit dependency tags select Preview inputs. Otherwise use this module's
# declared release requirement without resolving the module graph.
go_requirement = $$(GOWORK=off $(GO) mod edit -json | \
	jq -er --arg path "github.com/kuasar-sandbox/$(1)" '.Require[] | select(.Path == $$path) | .Version')
ACCELERATOR_VERSION ?= $(call go_requirement,accelerator)
CONNECTOR_VERSION ?= $(call go_requirement,connector)
# Artifact tag includes runtime-; the root Go module requirement does not.
RUNTIME_VERSION ?= runtime-$(call go_requirement,guest-runtime)

# Mixed release recipes run sub-makes with the jobserver on real builds. GNU
# Make executes recipes that directly reference $(MAKE) even under --dry-run.
release_make = $(MAKE)
release_recursive = $(if $(findstring n,$(filter-out -% %=%,$(firstword $(MAKEFLAGS)))),,+)

release:
	$(release_recursive)@set -e; accelerator_tag="$(ACCELERATOR_VERSION)"; \
	connector_tag="$(CONNECTOR_VERSION)"; runtime_tag="$(RUNTIME_VERSION)"; \
	workspace="$$(python3 -B "$(KUASAR_PLATFORM_DIR)/ci/integration/go_workspace.py" \
		--root .. --owners sandboxer --version "$(VERSION)" --dependency-tag "accelerator=$$accelerator_tag" --dependency-tag "connector=$$connector_tag" --dependency-tag "guest-runtime=$$runtime_tag")"; \
	$(release_make) build GOWORK="$$workspace" BUILD_VERSION="$(VERSION)" BINDIR="$(abspath $(BINDIR))"; \
	rm -rf "$(BUILD_DIR)/release-bundle"; \
	GOWORK="$$workspace" RELEASE_BIN_DIR="$(abspath $(BINDIR))" \
	RELEASE_SOURCE_ROOT="$(CURDIR)" \
	RELEASE_ACCELERATOR_SOURCE_DIR="$(abspath ../accelerator)" \
	RELEASE_CONNECTOR_SOURCE_DIR="$(abspath ../connector)" \
	RELEASE_GUEST_RUNTIME_SOURCE_DIR="$(abspath ../guest-runtime)" \
	SOURCE_DATE_EPOCH="$$(git show -s --format=%ct HEAD)" \
	RELEASE_ACCELERATOR_VERSION="$$accelerator_tag" \
	RELEASE_CONNECTOR_VERSION="$$connector_tag" \
	RELEASE_GUEST_RUNTIME_VERSION="$$runtime_tag" \
		bash scripts/release.sh package "$(VERSION)" "$(TARGET_ARCH)" "$(BUILD_DIR)/release-bundle"

test-release:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test-environment-tools.py
	bash scripts/test-release.sh

help:
	@echo "sandboxer. Targets:"
	@echo "  build              sandbox-ctl + cloud-hypervisor"
	@echo "  cloud-hypervisor   patched VMM consumed by sandbox-ctl"
	@echo "  sandbox-ctl        host control plane"
	@echo "  test-e2e-scripts   source/helper regressions; product E2E uses the prepared platform runner"
	@echo "  release            build a validated component release bundle"
	@echo "  test-release       test component release packaging"
	@echo "  test / vet / clean"
	@echo "  TARGET_ARCH        x86_64 (default) | aarch64"

.PHONY: check-version
# Verify the newly built clean release binaries on their native architecture.
check-version:
	@test "$(HOST_ARCH)" = "$(TARGET_ARCH)"
	@set -e; source="$(VERSION_TAG)"; \
	if [ -z "$$source" ]; then source="$$(git rev-parse HEAD | cut -c1-12)"; fi; \
	for name in sandbox-ctl; do \
	  binary="$(BINDIR)/$$name"; \
	  actual="$$("$$binary" --version)"; \
	  rc=0; "$$binary" --version unexpected >/dev/null 2>&1 || rc=$$?; \
	  if [ "$$rc" -ne 2 ]; then echo "$$name accepted extra version arguments" >&2; exit 1; fi; \
	  expected="$$name $(BUILD_VERSION) ($$source)"; \
	  if [ "$$actual" != "$$expected" ]; then printf 'expected %s, got %s\n' "$$expected" "$$actual" >&2; exit 1; fi; \
	done
