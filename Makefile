# Reproducible developer commands for booeluo. Requires Go (see go.mod).
# Container engine: make command line > shell > .env > Podman.
# Choose the engine that owns the library; never switch engines implicitly.

GO               ?= go
# deploy/compose.override.yaml (git-ignored; template
# deploy/compose.override.example.yaml) is added when it exists. Compose
# explicitly reads the repository-root .env (template .env.example).
# deploy/ remains the Compose project directory and relative path base.
# The old deploy/.env is deliberately ignored, even when .env is absent.
COMPOSE_OVERRIDE := $(wildcard deploy/compose.override.yaml)
# Optional AI (provider-backed steps; deploy/compose.ai.yaml). The switch and
# its two paths are read from the environment (or the make command line),
# else from .env, which Compose reads itself:
#   BOOELUO_AI_ENABLED       true | false (default false)
#   BOOELUO_AI_CONFIG_FILE   provider file (default ./config/providers.yaml)
#   BOOELUO_AI_SECRETS_DIR   provider key directory (default <secrets dir>/ai)
# Relative paths are relative to deploy/, as in Compose. When true, the
# overlay is added to $(COMPOSE) (before a local override, which therefore
# wins) and the profile `semantic` to compose-up / compose-down.
# DOTENV_FILE is an explicit test/isolation override; Make and Compose use
# the same selected file (or /dev/null when it does not exist).
DOTENV_FILE ?= .env
hash := \#
# $(call dotenv,NAME): the last NAME=value of $(DOTENV_FILE) without trailing
# blanks, an inline comment or surrounding quotes; empty when absent.
dotenv = $(if $(wildcard $(DOTENV_FILE)),$(shell sed -n 's/^$(1)=//p' '$(DOTENV_FILE)' | tail -n 1 | sed -e 's/[[:space:]]*$$//' -e 's/[[:space:]][[:space:]]*$(hash).*$$//' -e 's/^"\(.*\)"$$/\1/' -e "s/^'\(.*\)'\$$/\1/"))
# Resolve the deployment CLI once; explicit shell/command-line values keep
# their existing precedence (including custom executable paths for tests).
# Dotenv accepts literal docker or podman, with an unset/empty value using
# the historical Podman default. Export to keep recursive make consistent.
ifeq ($(origin CONTAINER_ENGINE),undefined)
CONTAINER_ENGINE := $(or $(call dotenv,CONTAINER_ENGINE),podman)
ifneq ($(CONTAINER_ENGINE),docker)
ifneq ($(CONTAINER_ENGINE),podman)
$(error CONTAINER_ENGINE in $(DOTENV_FILE) must be docker or podman)
endif
endif
endif
ifeq ($(strip $(CONTAINER_ENGINE)),)
$(error CONTAINER_ENGINE must not be empty)
endif
export CONTAINER_ENGINE
# Provider is independent of the engine. Explicit selection applies only to
# this invocation (no global Podman config edits). Auto uses Podman's own
# discovery and existing PODMAN_COMPOSE_PROVIDER override.
ifeq ($(origin COMPOSE_PROVIDER),undefined)
COMPOSE_PROVIDER := $(or $(call dotenv,COMPOSE_PROVIDER),auto)
endif
ifeq ($(filter auto docker-compose podman-compose,$(COMPOSE_PROVIDER)),)
$(error COMPOSE_PROVIDER must be auto, docker-compose or podman-compose)
endif
ifneq ($(words $(COMPOSE_PROVIDER)),1)
$(error COMPOSE_PROVIDER must select exactly one provider)
endif
ifeq ($(notdir $(CONTAINER_ENGINE)),docker)
ifeq ($(COMPOSE_PROVIDER),podman-compose)
$(error podman-compose requires CONTAINER_ENGINE=podman)
endif
endif
export COMPOSE_PROVIDER
# Keep custom test/advanced engine commands intact; only real Podman needs
# adaptation. Docker retains the direct official Compose plugin path.
COMPOSE_CLI = $(if $(filter podman,$(notdir $(CONTAINER_ENGINE))),bash deploy/compose-compat.sh $(CONTAINER_ENGINE) compose,$(CONTAINER_ENGINE) compose)

AI_ENABLED := $(or $(BOOELUO_AI_ENABLED),$(call dotenv,BOOELUO_AI_ENABLED),false)
ifneq ($(AI_ENABLED),true)
ifneq ($(AI_ENABLED),false)
$(error BOOELUO_AI_ENABLED must be true or false, not '$(AI_ENABLED)' (environment or $(DOTENV_FILE)))
endif
endif
AI_ON := $(filter true,$(AI_ENABLED))
# Existing deployments retain the YAML overlay until the operator selects
# managed mode. Managed is the provider-YAML-free startup path.
AI_MODE := $(or $(BOOELUO_AI_MODE),$(call dotenv,BOOELUO_AI_MODE),legacy)
ifeq ($(filter $(AI_MODE),legacy managed),)
$(error BOOELUO_AI_MODE must be legacy or managed)
endif
# Initial import policy is invocation-local, never read from .env.
# Only explicit install/ai-up default to auto. Internal and maintenance
# invocations pass the policy explicitly where needed.
IMPORT_AI ?= $(if $(filter 1,$(words $(MAKECMDGOALS))),$(if $(filter install install-plan ai-up,$(MAKECMDGOALS)),auto,0),0)
ifneq ($(IMPORT_AI),auto)
ifneq ($(IMPORT_AI),0)
ifneq ($(IMPORT_AI),1)
$(error IMPORT_AI must be auto, 0 or 1)
endif
endif
endif
INIT_KEY ?= 0
ifneq ($(INIT_KEY),0)
ifneq ($(INIT_KEY),1)
$(error INIT_KEY must be 0 or 1)
endif
ifneq ($(MAKECMDGOALS),ai-up)
$(error INIT_KEY=1 is only supported with the single goal ai-up)
endif
endif
AI_OVERLAY := $(if $(filter managed,$(AI_MODE)),deploy/compose.ai-managed.yaml,deploy/compose.ai.yaml)
COMPOSE_ENV_FILE := $(if $(wildcard $(DOTENV_FILE)),$(DOTENV_FILE),/dev/null)
COMPOSE          ?= $(COMPOSE_CLI) --env-file $(COMPOSE_ENV_FILE) -f deploy/compose.yaml $(if $(AI_ON),-f $(AI_OVERLAY) )$(if $(COMPOSE_OVERRIDE),-f $(COMPOSE_OVERRIDE))
# Secret files (git-ignored). BOOELUO_SECRETS_DIR (absolute) selects another
# directory, e.g. for a disposable test project; Compose reads the same
# variable (deploy/compose.yaml).
# Export the same absolute path to every Compose invocation. Do not let
# an unrelated dotenv value select different secrets than the Makefile.
export BOOELUO_SECRETS_DIR ?= $(CURDIR)/deploy/secrets
SECRETS_DIR := $(BOOELUO_SECRETS_DIR)
ifeq ($(filter /%,$(SECRETS_DIR)),)
$(error BOOELUO_SECRETS_DIR must be an absolute dedicated directory)
endif
DEPLOY_INFRA_SECRETS := postgres_password postgres_migrator_password postgres_app_password nats_jetstream_key
DEPLOY_APP_SECRETS := api_admin_token api_client_token moebooru_service_api_key
DEPLOY_BASE_SECRETS := $(DEPLOY_INFRA_SECRETS) $(DEPLOY_APP_SECRETS)
DEPLOY_EXTRA_SECRETS := booru_postgres_password moebooru_secret_key_base moebooru_password_salt moebooru_owner_password moebooru_app_password moebooru_admin_password
SECRET_FILES = bash deploy/secret-files.sh
NATS_PKI = bash deploy/nats-pki.sh
BIND_FILES = CONTAINER_ENGINE='$(CONTAINER_ENGINE)' bash deploy/bind-files.sh
PREPARE_SERVICE_KEY = $(SECRET_FILES) prepare '$(SECRETS_DIR)' moebooru_service_api_key
PREPARE_OPTIONAL_SECRETS = $(SECRET_FILES) prepare-existing '$(SECRETS_DIR)' booru_postgres_password moebooru_service_api_key
# Host paths of the provider file and the provider key directory, as seen
# from the repository root (Compose resolves relative ones against deploy/).
ai-host-path = $(if $(filter /%,$(1)),$(1),deploy/$(patsubst ./%,%,$(1)))
AI_CONFIG_HOST  := $(call ai-host-path,$(or $(BOOELUO_AI_CONFIG_FILE),$(call dotenv,BOOELUO_AI_CONFIG_FILE),./config/providers.yaml))
AI_SECRETS_RAW  := $(or $(BOOELUO_AI_SECRETS_DIR),$(call dotenv,BOOELUO_AI_SECRETS_DIR))
AI_SECRETS_HOST := $(if $(AI_SECRETS_RAW),$(call ai-host-path,$(AI_SECRETS_RAW)),$(SECRETS_DIR)/ai)
# Match Compose precedence, including an explicitly empty shell override.
AI_MASTER_KEY_PATH := $(if $(filter undefined,$(origin BOOELUO_AI_MASTER_KEY_FILE)),$(call dotenv,BOOELUO_AI_MASTER_KEY_FILE),$(BOOELUO_AI_MASTER_KEY_FILE))
# Topology recorded by `make bootstrap` (git-ignored; deploy/bootstrap.sh).
# BOOELUO_BOOTSTRAP_STATE selects another file (relative to the repo root).
BOOTSTRAP_STATE   := $(or $(BOOELUO_BOOTSTRAP_STATE),deploy/.bootstrap-state)
BOOTSTRAP_RECORDED := $(wildcard $(BOOTSTRAP_STATE))
RECORDED_PROFILES  := $(if $(BOOTSTRAP_RECORDED),$(shell sed -n 's/^profiles=//p' '$(BOOTSTRAP_STATE)'))
# Compose profiles for the bundled infrastructure (see deploy/compose.yaml).
# An explicit COMPOSE_PROFILES (command line or environment; empty = external
# PostgreSQL/NATS only) wins; otherwise the profiles recorded by
# `make bootstrap`, or bundled (postgres + nats) when nothing is recorded.
ifeq ($(origin COMPOSE_PROFILES),undefined)
ifneq ($(BOOTSTRAP_RECORDED),)
COMPOSE_PROFILES := $(RECORDED_PROFILES)
else
COMPOSE_PROFILES := bundled
endif
endif
# Credentials required by the selected topology. External PostgreSQL does not
# need an administrator credential in the runtime stack (except legacy mode).
LOCAL_PG = $(filter bundled bundled-postgres,$(subst $(comma), ,$(COMPOSE_PROFILES)))
LOCAL_BOORU_PG = $(filter bundled-postgres-booru,$(subst $(comma), ,$(COMPOSE_PROFILES)))
LOCAL_NATS = $(filter bundled bundled-nats,$(subst $(comma), ,$(COMPOSE_PROFILES)))
CORE_REQUIRED_SECRETS = postgres_migrator_password postgres_app_password $(if $(LOCAL_NATS),nats_jetstream_key) $(if $(or $(LOCAL_PG),$(filter 1,$(BOOELUO_LEGACY_SUPERUSER))),postgres_password) $(if $(LOCAL_BOORU_PG),booru_postgres_password)
# Profiles of compose-up / compose-down: the ones above plus `semantic`
# (worker-attributes, worker-vision) when AI is enabled.
comma := ,
UP_PROFILES = $(COMPOSE_PROFILES)$(if $(AI_ON),$(if $(filter semantic,$(subst $(comma), ,$(COMPOSE_PROFILES))),,$(if $(COMPOSE_PROFILES),$(comma))semantic))
# The storage/core paths deliberately exclude the optional AI overlay. Preserve
# the caller's project, env-file, TLS/local overlays and recorded infrastructure.
empty :=
space := $(empty) $(empty)
CORE_COMPOSE = $(strip $(subst -f deploy/compose.ai-managed.yaml,,$(subst -f deploy/compose.ai.yaml,,$(COMPOSE))))
CORE_PROFILES = $(subst $(space),$(comma),$(filter-out semantic,$(subst $(comma), ,$(COMPOSE_PROFILES))))
CORE_INFRA_PROFILES = $(subst $(space),$(comma),$(filter bundled bundled-postgres bundled-postgres-booru bundled-nats,$(subst $(comma), ,$(COMPOSE_PROFILES))))
CORE_SEMANTIC_PROFILES = $(CORE_PROFILES)$(if $(CORE_PROFILES),$(comma))semantic
# Bound restart loops and readiness waits (image build time is separate).
DEPLOY_WAIT_TIMEOUT ?= 300
DEPLOY_WAIT = --wait --wait-timeout $(DEPLOY_WAIT_TIMEOUT)
# Recover a usable core, but never report a failed requested AI start as success.
AI_RECOVER = echo "ai: requested startup failed; attempting core-only recovery (AI work stays pending)." >&2; \
  if $(MAKE) core-up; then echo "ai: core recovered; AI remains disabled in the running core. Fix the error and retry make ai-up." >&2; \
  else echo "ai: core recovery also failed; inspect the core service logs." >&2; fi; exit 1
# Runs deploy/bootstrap.sh with this Makefile's compose command. The counts
# POSTGRES_INSTANCES / NATS_INSTANCES reach it from the make command line or
# the environment (make exports both); their origin is reported in the plan.
BOOTSTRAP = COMPOSE='$(CORE_COMPOSE)' CONTAINER_ENGINE='$(CONTAINER_ENGINE)' \
  POSTGRES_INSTANCES_ORIGIN='$(origin POSTGRES_INSTANCES)' NATS_INSTANCES_ORIGIN='$(origin NATS_INSTANCES)' \
  deploy/bootstrap.sh

.PHONY: all check fmt fmt-check vet test test-race test-integration test-e2e test-acceptance test-storage-acceptance acceptance acceptance-isolated acceptance-topology acceptance-tlsauth build migrate compose-config compose-up compose-down secrets-init ai-check ai-status ai-unresolved ai-up ai-down ai-preflight ai-require-enabled ai-require-file ai-require-secrets bootstrap bootstrap-plan bootstrap-check ingestion-up ingestion-down metadata-up metadata-down semantic-up semantic-down

all: check

# Read the effective host CLI without invoking any container engine.
.PHONY: container-engine compose-provider
container-engine:
	@printf '%s\n' '$(CONTAINER_ENGINE)'

# Query actual selection for diagnostics/journals, not just the requested mode.
compose-provider:
	$(if $(filter podman,$(notdir $(CONTAINER_ENGINE))),@$(COMPOSE_CLI) provider,@printf '%s\n' docker-compose)

# The read-only commands never compile tools, pull images, or initialize state.
# Host Go is one way for developers to build the CLI in advance.
.PHONY: booeluoctl config plan validate
booeluoctl:
	$(GO) build -o bin/booeluoctl ./cmd/booeluoctl

config plan validate:
	@test -x bin/booeluoctl || { echo "Build bin/booeluoctl first (make booeluoctl)." >&2; exit 1; }
	@set -- "$@"; \
	  if [ "$${CONFIG+x}" = x ]; then set -- "$$@" --config "$$CONFIG"; fi; \
	  if [ "$${ENV_FILE+x}" = x ]; then set -- "$$@" --env-file "$$ENV_FILE"; fi; \
	  exec bin/booeluoctl "$$@"

check:
	$(GATE_HOST)
	@set -e; echo '[CHECK] Go modules'; $(GO) mod verify
	@set -e; for target in fmt-check vet test build compose-config; do \
	  echo "[CHECK] $target"; \
	  if $(MAKE) "$target"; then echo "[PASS] $target"; else echo "[FAIL] $target; see the preceding tool output" >&2; exit 1; fi; \
	done

fmt:
	gofmt -w .

fmt-check:
	@out="$$(gofmt -l .)"; if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi

vet:
	$(GO) vet ./...

test:
	BOOELUO_BOOTSTRAP_TEST_ENGINE=$${BOOELUO_BOOTSTRAP_TEST_ENGINE:-$(CONTAINER_ENGINE)} $(GO) test ./...

# Host-only orchestration tests can run without a container engine or Go.
.PHONY: test-deployment-unit test-deployment test-deployment-live test-deployment-stack deployment-prepare bootstrap-recover
test-deployment-unit:
	bash tests/deployment/container-engine.sh
	bash tests/deployment/secret-files.sh
	bash tests/deployment/ai-managed-key.sh
	bash tests/deployment/bind-files.sh
	bash tests/deployment/ingestion-start.sh
	bash tests/deployment/sync-images.sh
	bash tests/deployment/core-startup.sh
	bash tests/deployment/runtime-startup.sh
	bash tests/deployment/lifecycle.sh
	bash tests/deployment/clamav-reload.sh
	bash tests/deployment/deployment-check.sh
	bash tests/deployment/compose-model.sh
	bash tests/deployment/quadlet-lifecycle.sh
	python3 -B tests/deployment/test_render_quadlets.py
	python3 -B tests/deployment/compose-native.py

# Both engines use the same Compose/model tests; a missing provider fails here.
test-deployment: test-deployment-unit
	$(GATE_HOST)
	BOOELUO_BOOTSTRAP_TEST_ENGINE=$(CONTAINER_ENGINE) $(GO) test -count=1 ./tests/bootstrap/...
	$(MAKE) compose-config

# Full local-library lifecycle and verified upload; both supported engines.
test-deployment-stack:
	CONTAINER_ENGINE=$(CONTAINER_ENGINE) bash tests/deployment/live-stack.sh

# Live infrastructure test: unique disposable project, never the real stack.
test-deployment-live:
	$(COMPOSE_CLI) version
	$(CONTAINER_ENGINE) info >/dev/null
	@test -n "$${BOOELUO_BOOTSTRAP_LIVE_PROJECT}" || { echo "Set BOOELUO_BOOTSTRAP_LIVE_PROJECT=booeluo-<unique-test-name>" >&2; exit 1; }
	BOOELUO_BOOTSTRAP_LIVE=1 BOOELUO_BOOTSTRAP_TEST_ENGINE=$(CONTAINER_ENGINE) $(GO) test -count=1 -v -run '^TestBootstrapLive$$' ./tests/bootstrap/

test-race:
	$(GO) test -race ./...

# Integration tests (real PostgreSQL 18 + pgvector, and NATS JetStream).
# Requires BOOELUO_TEST_POSTGRES_DSN, e.g.
#   postgres://user:pass@127.0.0.1:5432/db?sslmode=disable
# Each test creates and drops its own schema; the role must be allowed to
# create schemas and (once per database) the vector extension.
# NATS tests additionally need BOOELUO_TEST_NATS_URL, BOOELUO_TEST_NATS_USER
# and BOOELUO_TEST_NATS_PASSWORD (skipped otherwise). They delete and
# recreate the IMAGEGRAPH_* streams: use a disposable NATS server only.
test-integration:
	@test -n "$$BOOELUO_TEST_POSTGRES_DSN" || { echo "BOOELUO_TEST_POSTGRES_DSN is required"; exit 1; }
	# BOOELUO_TEST_E2E is cleared: the e2e test and the natsjs tests both reset
	# the IMAGEGRAPH_* streams and must never share a broker concurrently.
	# -p 1: the natsjs and outbox suites reset the same JetStream streams, so
	# packages run one at a time. -parallel 4 and the modest per-test pools
	# keep the shared PostgreSQL within its memory limit (C1: OOM at 2 GiB).
	BOOELUO_TEST_E2E= $(GO) test -p 1 -parallel 4 -count=1 -race ./cmd/migrate/ ./internal/infrastructure/postgres/... ./internal/infrastructure/natsjs/... ./internal/modules/coordinator/... ./internal/modules/embedding/... ./internal/modules/api/... ./internal/modules/cleanup/... ./internal/infrastructure/staging/... ./internal/modules/outbox/... ./internal/runtime/... ./internal/modules/pipeline/... ./internal/modules/knowledgesvc/... ./internal/modules/writeback/... ./internal/modules/lifecycle/... ./internal/modules/s5wire/... ./internal/modules/aiwire/... ./tests/s4regions/...

# In-process end-to-end tests (HTTP -> coordinator -> outbox -> JetStream ->
# worker -> HTTP/SSE) for a fixture job and a staged upload. Needs the PostgreSQL and NATS variables
# of test-integration; it resets the IMAGEGRAPH_* streams, so it runs on its
# own, never concurrently with the natsjs tests.
test-e2e:
	@test -n "$$BOOELUO_TEST_POSTGRES_DSN" -a -n "$$BOOELUO_TEST_NATS_URL" || { echo "BOOELUO_TEST_POSTGRES_DSN and BOOELUO_TEST_NATS_URL are required"; exit 1; }
	BOOELUO_TEST_E2E=1 $(GO) test -count=1 -race -run '^TestE2E' ./internal/modules/api/

build:
	$(GO) build ./...

# One-shot schema migration binary: bin/migrate -config <file> [-verify] [-create-schema] [-provision-nats]
migrate:
	$(GO) build -o bin/migrate ./cmd/migrate

# Validates the Compose file with and without the bundled infrastructure,
# with a non-default PostgreSQL schema, with the TLS overlay plus TLS
# settings, with the committed .env and override templates, and with the
# acceptance overlays, and with the opt-in ingestion and metadata profiles
# (alone and with the Booru overlay; placeholder paths and ports; nothing is
# read or started), and with the AI overlay deploy/compose.ai.yaml plus the
# profile `semantic` (default and explicit provider paths, alone and with the
# Booru overlay). A local deploy/compose.override.yaml is included when present.
# Then every bootstrap topology, POSTGRES_INSTANCES 0|1|2 x NATS_INSTANCES
# 0|1 (profiles and checks of deploy/bootstrap.sh render; external
# placeholder hosts where no local server is selected; no state, volume or
# secret is read).
compose-config:
	COMPOSE_PROFILES= $(COMPOSE) config --quiet
	COMPOSE_PROFILES=bundled $(COMPOSE) config --quiet
	COMPOSE_PROFILES=bundled BOOELUO_POSTGRES_SCHEMA=booeluo_dev BOOELUO_MIGRATE_CREATE_SCHEMA=true $(COMPOSE) config --quiet
	COMPOSE_PROFILES=bundled,ingestion BOOELUO_SECRETS_DIR=/nonexistent/booeluo-secrets $(COMPOSE) config --quiet
	COMPOSE_PROFILES=bundled,booru,semantic BOOELUO_SECRETS_DIR=/nonexistent/booeluo-secrets \
	  $(COMPOSE) -f deploy/compose.booru.yaml config --quiet
	COMPOSE_PROFILES=bundled,booru,ingestion BOOELUO_SECRETS_DIR=/nonexistent/booeluo-secrets \
	  $(COMPOSE) -f deploy/compose.booru.yaml config --quiet
	COMPOSE_PROFILES=ingestion BOOELUO_SECRETS_DIR=/nonexistent/booeluo-secrets BOOELUO_POSTGRES_HOST=db.example.invalid \
	  BOOELUO_NATS_URL=nats://nats.example.invalid:4222 BOOELUO_BOORU_ENDPOINT=https://booru.example.invalid \
	  BOOELUO_INGESTION_POSTGRES_USER=booeluo_ingestion $(COMPOSE) config --quiet
	COMPOSE_PROFILES=bundled,metadata BOOELUO_SECRETS_DIR=/nonexistent/booeluo-secrets $(COMPOSE) config --quiet
	COMPOSE_PROFILES=bundled,booru,ingestion,metadata BOOELUO_SECRETS_DIR=/nonexistent/booeluo-secrets \
	  $(COMPOSE) -f deploy/compose.booru.yaml config --quiet
	COMPOSE_PROFILES=metadata BOOELUO_SECRETS_DIR=/nonexistent/booeluo-secrets BOOELUO_POSTGRES_HOST=db.example.invalid \
	  BOOELUO_NATS_URL=nats://nats.example.invalid:4222 BOOELUO_BOORU_ENDPOINT=https://booru.example.invalid \
	  BOOELUO_METADATA_POSTGRES_USER=booeluo_metadata $(COMPOSE) config --quiet
	COMPOSE_PROFILES=bundled-nats,ingestion,metadata BOOELUO_SECRETS_DIR=/nonexistent/booeluo-secrets BOOELUO_TLS_DIR=/nonexistent/booeluo-tls \
	  BOOELUO_POSTGRES_SSLMODE=verify-full BOOELUO_POSTGRES_SSLROOTCERT=/run/tls/pg-ca.pem \
	  BOOELUO_NATS_URL=tls://nats.internal:4222 BOOELUO_NATS_TLS_CA_FILE=/run/tls/nats-ca.pem \
	  BOOELUO_BOORU_ENDPOINT=https://booru.example.invalid BOOELUO_BOORU_TLS_CA_FILE=/run/tls/booru-ca.pem \
	  $(COMPOSE) -f deploy/compose.tls.yaml config --quiet
	COMPOSE_PROFILES=bundled-nats BOOELUO_TLS_DIR=/nonexistent/booeluo-tls \
	  BOOELUO_POSTGRES_SSLMODE=verify-full BOOELUO_POSTGRES_SSLROOTCERT=/run/tls/pg-ca.pem \
	  BOOELUO_NATS_URL=tls://nats.internal:4222 BOOELUO_NATS_TLS_CA_FILE=/run/tls/nats-ca.pem \
	  BOOELUO_API_TLS_CERT_FILE=/run/tls/api.pem BOOELUO_API_TLS_KEY_FILE=/run/tls/api.key \
	  $(COMPOSE) -f deploy/compose.tls.yaml config --quiet
	COMPOSE_PROFILES=bundled,semantic BOOELUO_SECRETS_DIR=/nonexistent/booeluo-secrets \
	  $(COMPOSE) -f deploy/compose.ai.yaml config --quiet
	COMPOSE_PROFILES=bundled,booru,ingestion,metadata,semantic BOOELUO_SECRETS_DIR=/nonexistent/booeluo-secrets \
	  BOOELUO_AI_CONFIG_FILE=/nonexistent/booeluo-providers.yaml BOOELUO_AI_SECRETS_DIR=/nonexistent/booeluo-ai-keys \
	  $(COMPOSE) -f deploy/compose.ai.yaml -f deploy/compose.booru.yaml config --quiet
	COMPOSE_PROFILES=bundled $(COMPOSE_CLI) --env-file .env.example -f deploy/compose.yaml \
	  -f deploy/compose.override.example.yaml config --quiet
	COMPOSE_PROFILES=bundled BOOELUO_ACC_SECRETS_DIR=/nonexistent/booeluo-acc BOOELUO_ACC_PG_PORT=55450 \
	  BOOELUO_ACC_NATS_PORT=54240 BOOELUO_ACC_NATS_MON_PORT=54241 BOOELUO_ACC_API_PORT=18090 \
	  $(COMPOSE) -f tests/acceptance/compose.acceptance.yaml -f tests/acceptance/compose.isolated.yaml config --quiet
	@set -e; for pg in 0 1 2; do for n in 0 1; do \
	  if [ $$pg = 0 ]; then ph="BOOELUO_POSTGRES_HOST=db.example.invalid"; else ph=; fi; \
	  if [ $$n = 0 ]; then nh="BOOELUO_NATS_URL=nats://nats.example.invalid:4222"; else nh=; fi; \
	  env -u BOOELUO_POSTGRES_HOST -u BOOELUO_NATS_URL -u BOOELUO_BOORU_POSTGRES_HOST -u BOOELUO_CONFIG_FILE \
	    -u BOOELUO_API_POSTGRES_HOST -u BOOELUO_COORDINATOR_POSTGRES_HOST -u BOOELUO_OUTBOX_POSTGRES_HOST -u BOOELUO_EMBEDDING_POSTGRES_HOST \
	    -u BOOELUO_INGESTION_POSTGRES_HOST -u BOOELUO_METADATA_POSTGRES_HOST \
	    $$ph $$nh BOOELUO_SECRETS_DIR=/nonexistent/booeluo-secrets POSTGRES_INSTANCES=$$pg NATS_INSTANCES=$$n \
	    $(BOOTSTRAP) render; \
	done; done

# Creates local secret files (database and broker passwords, API bearer
# tokens and the Booru service key) with random values if absent. Restore the
# original service key first for an existing Booru or external service.
# Never overwrites existing secrets. The directory is private to the current
# user; the files are world-readable so the container users (which differ from
# the host user) can read the bind-mounted secrets. Values are alphanumeric
# and start with a letter, as NATS config variable resolution requires.
# It also creates the default provider key directory <secrets dir>/ai when it
# is missing (mode 0755 inside the private secrets directory, so the
# container user can list it once it is bind-mounted); it never creates,
# changes or reads a key file there, and never touches an existing directory
# or a directory selected with BOOELUO_AI_SECRETS_DIR.
.PHONY: application-secrets-init compose-up-secrets
secrets-init:
	@$(SECRET_FILES) init '$(SECRETS_DIR)' $(DEPLOY_INFRA_SECRETS)
	@$(NATS_PKI) init '$(SECRETS_DIR)'
	@$(MAKE) application-secrets-init

# Do not generate database/broker passwords here. Bootstrap owns local
# infrastructure credentials; an external deployment must supply its own.
application-secrets-init:
	@$(SECRET_FILES) init '$(SECRETS_DIR)' $(DEPLOY_APP_SECRETS)
	@$(MAKE) ai-managed-directory
	@d='$(SECRETS_DIR)/ai'; if [ -d "$$d" ]; then echo "$$d exists, keeping it"; \
	  else mkdir "$$d" && chmod 755 "$$d" && echo "created $$d (provider API key files go here; none is created)"; fi

# Check before application startup, including for a recorded external topology.
# A missing live credential is an error, not a request to generate a new one.
compose-up-secrets:
	@$(SECRET_FILES) prepare '$(SECRETS_DIR)' $(CORE_REQUIRED_SECRETS) || { echo 'compose-up: run make bootstrap-plan and make bootstrap for new local infrastructure; restore existing or supply external credentials. Never regenerate a live password.' >&2; exit 1; }
	$(if $(LOCAL_NATS),@$(NATS_PKI) prepare '$(SECRETS_DIR)' || { echo 'compose-up: NATS mTLS PKI missing or invalid; run make bootstrap or supply NATS TLS certificates.' >&2; exit 1; })
	@$(MAKE) application-secrets-init

# Recheck managed secrets and built-in shared bind sources after replacement.
# Custom/external sources remain the operator's responsibility.
deployment-prepare:
	@$(MAKE) ai-managed-directory
	@$(SECRET_FILES) prepare-existing '$(SECRETS_DIR)' $(DEPLOY_BASE_SECRETS) $(DEPLOY_EXTRA_SECRETS)
	@$(NATS_PKI) prepare-existing '$(SECRETS_DIR)'
	@$(BIND_FILES) -- env $(LIBRARY_COMPOSE)
	$(if $(AI_ON),@COMPOSE_PROFILES='$(UP_PROFILES)' $(BIND_FILES) -- $(COMPOSE))

# Builds the role images (explicit tags, never latest) and starts the stack:
# bundled PostgreSQL and NATS (COMPOSE_PROFILES, default "bundled"), the
# one-shot migrate (migrations, profile seeding, fixture registration,
# JetStream provisioning), then the api, coordinator, outbox and
# worker-embedding, which all depend on migrate with
# service_completed_successfully. --wait accepts the exited migrate (exit 0)
# and waits until postgres, nats and every role report healthy (role health
# checks run `/app -healthcheck`; needs an engine that runs health checks,
# e.g. Podman with a systemd user session). Docker Compose v2.20.2+ provider.
#
# When `make bootstrap` recorded a topology, its profiles are used (so a
# second PostgreSQL server is started and stopped with the rest) and the
# recorded topology is checked against the current environment first
# (bootstrap-check; refuses e.g. an external-only topology whose roles still
# point at the bundled service names).
#
# An enabled AI configuration is checked before recreating application roles.
# If the optional start fails, restore core-only service and return nonzero.
# Storage roles keep their own targets; never start a privileged provisioner here.
.PHONY: core-up core-stop-semantic ai-start-configured ai-recreate
ifneq ($(CHECK),1)
compose-up:
	$(check-ai-import-mode)
	$(GATE_CORE)
	$(if $(and $(AI_ON),$(filter managed,$(AI_MODE))),@$(MAKE) ai-managed-key-check)
	$(if $(BOOTSTRAP_RECORDED),@$(MAKE) bootstrap-check)
	@$(MAKE) compose-up-secrets
	@COMPOSE_PROFILES='$(CORE_PROFILES)' $(BIND_FILES) -- $(CORE_COMPOSE)
	@$(MAKE) processing-db-preflight
	@$(PREPARE_OPTIONAL_SECRETS)
ifeq ($(AI_ENABLED),true)
	@if $(MAKE) ai-start-configured; then :; else $(AI_RECOVER); fi
	@$(MAKE) IMPORT_AI='$(IMPORT_AI)' ai-ensure-initial-release
else
	@$(MAKE) core-stop-semantic
	COMPOSE_PROFILES=$(CORE_PROFILES) $(CORE_COMPOSE) up -d --build $(DEPLOY_WAIT)
endif
endif

# Explicit recovery/maintenance path; command-line false overrides .env.
# Stop previous semantic workers before recreating API/embedding without AI.
# Do not delete jobs, containers' volumes, provider files or budget state.
ifneq ($(CHECK),1)
core-up:
	$(GATE_CORE)
	@$(MAKE) IMPORT_AI=0 BOOELUO_AI_ENABLED=false COMPOSE='$(CORE_COMPOSE)' COMPOSE_PROFILES='$(CORE_INFRA_PROFILES)' compose-up
endif

ifneq ($(CHECK),1)
core-stop-semantic:
	$(GATE_CORE_CONTROL)
	COMPOSE_PROFILES=$(CORE_SEMANTIC_PROFILES) $(CORE_COMPOSE) stop worker-attributes worker-vision
endif

ifneq ($(CHECK),1)
ai-start-configured: ai-require-enabled
	$(GATE_AI)
	@$(MAKE) ai-preflight
	@$(MAKE) ai-check
	COMPOSE_PROFILES=$(UP_PROFILES) $(COMPOSE) up -d --build $(DEPLOY_WAIT)
	@$(AI_NOTE)
endif

# Stops containers but keeps volumes (durable data). Remove volumes manually
# with `$(COMPOSE) down -v` only when intended. Uses the recorded bootstrap
# profiles when present, so no bundled server is left running.
ifneq ($(CHECK),1)
compose-down:
	$(GATE_CORE_CONTROL)
	COMPOSE_PROFILES=$(UP_PROFILES) $(COMPOSE) down
endif

# Optional AI (deploy/compose.ai.yaml; switch BOOELUO_AI_ENABLED, see the top
# of this file and .env.example).
#   make ai-check       build the current migrate image, validate the provider
#                       file and print its non-secret summary (no database,
#                       no key, no provider call). Works before AI is enabled.
#   make ai-status      managed release/role observations and native budgets;
#                       legacy mode retains migrate -budget-status
#   make ai-unresolved  reservations whose outcome is unknown
#                       (migrate -budget-unresolved)
#   make ai-import      import, validate and publish the first managed release
#                       (preview/review ID and draft-only are optional)
#   make ai-up          preflight, migrate, recreate and optionally initialize;
#                       start worker-attributes and worker-vision and recreate
#                       api and worker-embedding so they read the current
#                       provider file (migrate runs first and provisions the
#                       AI state)
#   make ai-down        stop semantic workers and restore core-only API/embedding
# ai-status, ai-unresolved, ai-up and ai-down need BOOELUO_AI_ENABLED=true;
# otherwise they print how to enable AI and fail. Each one-shot runs the
# migrate image with --no-deps: nothing else is started.
#
# ai-up is for an already deployed library; it does not start coordinator
# or outbox. For first installation follow docs/installation.md.
# Prerequisites of the semantic plans, which this Makefile never starts
# implicitly: Moebooru (make booru-secrets-init booru-image booru-provision
# booru-up; docs/booru.md), worker-ingestion (make ingestion-up) and, for the
# optional metadata step, worker-metadata (make metadata-up).
# ai-check may run before AI is enabled. Insert its overlay before the
# local override, exactly as COMPOSE does when enabled. Preserve custom
# COMPOSE commands and any later compatibility overlays.
AI_COMPOSE = $(if $(AI_ON),$(COMPOSE),$(if $(and $(COMPOSE_OVERRIDE),$(findstring -f $(COMPOSE_OVERRIDE),$(COMPOSE))),$(subst -f $(COMPOSE_OVERRIDE),-f $(AI_OVERLAY) -f $(COMPOSE_OVERRIDE),$(COMPOSE)),$(COMPOSE) -f $(AI_OVERLAY)))
ifeq ($(AI_MODE),managed)
AI_HOWTO = { echo "Managed AI is not enabled. Set BOOELUO_AI_ENABLED=true and BOOELUO_AI_MODE=managed in .env."; \
  echo "Review the destination policy and credential authority in docs/dynamic-ai-provider-management.md."; \
  echo "For initial YAML import, prepare the source and keys, then run make ai-up (existing running core); see docs/installation.md."; }
else
AI_HOWTO = { echo "AI is not enabled (BOOELUO_AI_ENABLED=$(AI_ENABLED)). To enable it:"; \
  echo "  1. cp deploy/config/providers.example.yaml deploy/config/providers.yaml   and edit it"; \
  echo "  2. put the provider API key in a file under $(AI_SECRETS_HOST)/ (make secrets-init creates the directory;"; \
  echo "     the file name is api_key_file of the provider file; mode 0644)"; \
  echo "  3. set BOOELUO_AI_ENABLED=true in .env"; \
  echo "  4. make ai-check, then follow docs/installation.md for a new library or docs/operations.md for an existing one"; }
endif
AI_NOTE = echo "ai: enabled (mode $(AI_MODE)); worker-attributes and worker-vision run with the profile semantic."; \
  echo "ai: analysis requires a complete installed library (make up); see docs/installation.md. Status: make ai-status"; \
  echo "ai: compose-up and ai-up do not start Moebooru, ingestion or metadata. For granular local setup, follow docs/installation.md: make booru-up, make ingestion-up, make metadata-up. Preserve the existing moebooru_service_api_key (docs/booru.md)."

ai-require-enabled:
	@if [ '$(AI_ENABLED)' != true ]; then $(AI_HOWTO) >&2; exit 1; fi

ai-require-file:
ifeq ($(AI_MODE),managed)
	@echo 'ai: managed registry; no providers.yaml required'
else
	@test -f '$(AI_CONFIG_HOST)' || { echo "ai: the provider file $(AI_CONFIG_HOST) does not exist: cp deploy/config/providers.example.yaml deploy/config/providers.yaml and edit it (or point BOOELUO_AI_CONFIG_FILE at your file)" >&2; exit 1; }
endif

# The one-shot migrate container mounts the stack secrets; a missing bind
# source would be created as an empty directory by some engines, so the
# one-shot AI commands refuse to run before the secrets exist.
ai-require-secrets:
	@for f in $(CORE_REQUIRED_SECRETS) $(DEPLOY_APP_SECRETS); do \
	  test -f '$(SECRETS_DIR)'/$$f || { echo "ai: $(SECRETS_DIR)/$$f is missing: run make bootstrap and make application-secrets-init first (or make secrets-init only for a disposable local setup)" >&2; exit 1; }; \
	done
	@$(SECRET_FILES) prepare '$(SECRETS_DIR)' $(CORE_REQUIRED_SECRETS) $(DEPLOY_APP_SECRETS)
	$(if $(LOCAL_NATS),@$(NATS_PKI) prepare '$(SECRETS_DIR)')

# Everything the AI roles mount must exist before any container is created
# (a missing bind source would otherwise be created as an empty directory by
# some engines, or fail late). Key files that the container user cannot read
# are reported by name; no file content is read.
ai-preflight:
	@$(MAKE) compose-up-secrets
	@$(MAKE) ai-managed-directory
	@$(MAKE) ai-managed-key-check
	@$(MAKE) ai-require-file
	@COMPOSE_PROFILES='$(UP_PROFILES)' $(BIND_FILES) -- $(COMPOSE)
	@if [ '$(AI_MODE)' = managed ]; then :; else test -d '$(AI_SECRETS_HOST)' || { echo "ai: the provider key directory $(AI_SECRETS_HOST) does not exist: create it (mode 0755) and put the key files there, or unset BOOELUO_AI_SECRETS_DIR to use $(SECRETS_DIR)/ai (make application-secrets-init)" >&2; exit 1; }; fi
	@test -s '$(SECRETS_DIR)/moebooru_service_api_key' || { echo "ai: $(SECRETS_DIR)/moebooru_service_api_key is missing: worker-attributes (profile semantic) reads stored originals through Moebooru. Run make booru-secrets-init, then set up Moebooru (docs/booru.md)" >&2; exit 1; }
	@$(PREPARE_SERVICE_KEY)
	@if [ '$(AI_MODE)' = legacy ]; then for f in '$(AI_SECRETS_HOST)'/*; do \
	  [ -f "$$f" ] || continue; case "$$f" in *.example) continue ;; esac; \
	  [ -n "$$(find "$$f" -maxdepth 0 -perm -004)" ] || echo "ai: warning: $$f is not readable by the container user (UID 65532): chmod 644 '$$f'" >&2; \
	done; fi

.PHONY: ai-managed-directory ai-managed-key-init ai-managed-key-check ai-managed-key-init-existing ai-managed-key-init-plan
ai-managed-directory:
	@d='$(SECRETS_DIR)/ai-managed'; test ! -L "$$d" || { echo 'Refusing symlinked managed key directory' >&2; exit 1; }; if [ ! -d "$$d" ]; then mkdir "$$d" && chmod 755 "$$d"; fi

# Explicit, create-only key initialization. The enclosing secrets directory
# must remain private (0700); the dedicated read-only mount is visible only
# to API and provider execution roles. Never silently replace a lost key.
ai-managed-key-init: application-secrets-init
	@set -eu; d='$(SECRETS_DIR)/ai-managed'; f="$$d/master.key"; \
	  if [ -e "$$f" ] || [ -L "$$f" ]; then echo 'managed master key already exists; not replacing'; exit 0; fi; \
	  umask 077; tmp=$$(mktemp "$$d/.key.XXXXXX"); trap 'rm -f "$$tmp"' EXIT HUP INT TERM; \
	  openssl rand -base64 32 > "$$tmp"; chmod 444 "$$tmp"; ln -T -- "$$tmp" "$$f"; \
	  echo 'created managed master key; store a protected backup before use'
	@bash deploy/ai-managed-key-check.sh '$(SECRETS_DIR)/ai-managed' /run/secrets/ai-managed/master.key

# The migrate role deliberately does not mount the credential authority.
# Check the standard host bind before replacing any execution role.
ai-managed-key-check:
ifeq ($(AI_MODE),managed)
	@bash deploy/ai-managed-key-check.sh '$(SECRETS_DIR)/ai-managed' '$(AI_MASTER_KEY_PATH)'
endif

# Explicit first enable on an already installed, compatible local library.
# Check the actual application database, not merely the active release pointer.
# Never infer that missing ciphertext authority can be replaced. The one-shot
# process neither starts workers nor calls providers. A lost key fails closed.
ai-managed-key-init-plan: ai-require-enabled library-install-complete
	@test '$(AI_MODE)' = managed && test '$(AI_MASTER_KEY_PATH)' = /run/secrets/ai-managed/master.key || { echo 'ai: first enable requires Managed mode and the standard master-key path' >&2; exit 1; }
	$(GATE_AI)
	@test -f '$(BOOTSTRAP_STATE)' || { echo 'ai: use guarded install for a fresh library; recorded installed library required here' >&2; exit 1; }
	@$(MAKE) library-guard GUARD_MODE=existing
	@$(MAKE) bootstrap-check
	$(call require-secret-files,$(sort $(CORE_REQUIRED_SECRETS) $(DEPLOY_APP_SECRETS)))
	@bash deploy/ai-managed-key-check.sh '$(SECRETS_DIR)/ai-managed' '$(AI_MASTER_KEY_PATH)' init-plan
	@echo 'ai: if the key is missing, apply must prove unused credential authority in the actual migrated database before creation; static CHECK does not query it.'

# Require successful one-shot exit AND the exact expected result line.
# Compose build/progress output may share stdout; never compare it as a whole.
ai-managed-key-init-existing: ai-managed-key-init-plan
	@$(MAKE) ai-require-secrets
	@$(MAKE) ai-managed-directory
	@set -eu; key='$(SECRETS_DIR)/ai-managed/master.key'; \
	  if [ -e "$$key" ] || [ -L "$$key" ]; then $(MAKE) ai-managed-key-check; \
	  else \
	    COMPOSE_PROFILES='$(UP_PROFILES)' $(BIND_FILES) api -- $(COMPOSE); \
	  state=$$(COMPOSE_PROFILES='$(UP_PROFILES)' $(COMPOSE) run --build --rm --no-deps -T -e BOOELUO_PROVIDERS_MANAGED_CREDENTIAL_KEY_FILE= api -ai-import=key-init-check); \
	    state=$$(printf '%s\n' "$$state" | grep -x 'uninitialized') && test "$$state" = uninitialized || { echo 'ai: probe did not prove unused credential authority; refusing initialization' >&2; exit 1; }; \
	    $(MAKE) ai-managed-key-init; \
	  fi

ai-check: ai-require-file ai-require-secrets ai-managed-key-check
	@COMPOSE_PROFILES='$(UP_PROFILES)' $(BIND_FILES) migrate -- $(AI_COMPOSE)
	$(if $(AI_ON),,@echo "ai-check: BOOELUO_AI_ENABLED is not true: validating $(AI_MODE) configuration only; nothing uses it until AI is enabled")
	COMPOSE_PROFILES=$(UP_PROFILES) $(AI_COMPOSE) run --build --rm --no-deps migrate -ai-check

# Managed status needs the database but no live API listener. The old
# complete native ledger report remains available for recovery/accounting.
AI_STATUS_BUDGET_ONLY ?= 0
ai-status: ai-require-enabled
ifeq ($(AI_MODE):$(AI_STATUS_BUDGET_ONLY),managed:0)
	COMPOSE_PROFILES=$(UP_PROFILES) $(COMPOSE) run --rm --no-deps -T api -ai-import=status
else
	@$(MAKE) ai-require-file ai-require-secrets
	@COMPOSE_PROFILES='$(UP_PROFILES)' $(BIND_FILES) migrate -- $(COMPOSE)
	COMPOSE_PROFILES=$(UP_PROFILES) $(COMPOSE) run --rm --no-deps migrate -budget-status
endif

# The original v2 YAML and its credential directory are visible only to
# these one-shot import commands, never the ordinary managed containers.
AI_IMPORT_COMPOSE = $(if $(and $(COMPOSE_OVERRIDE),$(findstring -f $(COMPOSE_OVERRIDE),$(COMPOSE))),$(subst -f $(COMPOSE_OVERRIDE),-f deploy/compose.ai-import.yaml -f $(COMPOSE_OVERRIDE),$(COMPOSE)),$(COMPOSE) -f deploy/compose.ai-import.yaml)
.PHONY: ai-import-source-check ai-import-require ai-import-preview ai-import-check ai-import ai-check-initial-import ai-ensure-initial-release
AI_IMPORT_DRAFT_ONLY ?= 0
ifneq ($(AI_IMPORT_DRAFT_ONLY),0)
ifneq ($(AI_IMPORT_DRAFT_ONLY),1)
$(error AI_IMPORT_DRAFT_ONLY must be 0 or 1)
endif
endif
export AI_IMPORT_REVIEW
# After the ordinary role-startup gate, inspect the database through the
# running API image before mounting ANY legacy files. Failure here is an
# initialization failure, not a reason to tear down healthy storage roles.
ai-ensure-initial-release:
ifeq ($(AI_MODE):$(IMPORT_AI),managed:1)
	@set -eu; state=$$(COMPOSE_PROFILES=$(UP_PROFILES) $(COMPOSE) exec -T api /app -ai-import=state); \
	  state=$$(printf '%s\n' "$$state" | grep -xE 'active|pending') || { echo 'ai: registry probe did not return an expected state' >&2; exit 1; }; \
	  case "$$state" in \
	    active) echo 'ai: existing active release retained; legacy import skipped' ;; \
	    pending) $(MAKE) ai-import AI_IMPORT_DRAFT_ONLY=0 AI_IMPORT_REVIEW= ;; \
	    *) echo 'ai: unexpected registry state; refusing bootstrap import' >&2; exit 1 ;; \
	  esac
endif
# Check the authoritative pointer after migrations, before replacing any AI
# role. Use the matching built API image; never mount legacy files for an
# already-published registry. The post-start gate still rechecks state and
# performs the real import/publication with the normal CAS.
ai-check-initial-import:
ifeq ($(AI_MODE):$(IMPORT_AI),managed:1)
	@set -eu; state=$$(COMPOSE_PROFILES=$(UP_PROFILES) $(COMPOSE) run --build --rm --no-deps -T api -ai-import=state); \
	  state=$$(printf '%s\n' "$$state" | grep -xE 'active|pending') || { echo 'ai: registry probe did not return an expected state' >&2; exit 1; }; \
	  case "$$state" in \
	    active) echo 'ai: existing active release retained; import preflight skipped' ;; \
	    pending) $(MAKE) ai-import-check ;; \
	    *) echo 'ai: unexpected registry state; refusing bootstrap import' >&2; exit 1 ;; \
	  esac
endif

# Read-only source check: fresh install-plan can validate presence before
# privileged provisioning. Existing startup checks only after active=0.
ai-import-source-check:
	@test -r '$(AI_CONFIG_HOST)' && test -f '$(AI_CONFIG_HOST)' || { echo 'ai-import: legacy provider YAML is missing or unreadable' >&2; exit 1; }
	@test -d '$(AI_SECRETS_HOST)' || { echo 'ai-import: legacy provider key directory is missing' >&2; exit 1; }

ai-import-require: ai-require-enabled
	@test '$(AI_MODE)' = managed || { echo 'ai-import: BOOELUO_AI_MODE=managed is required' >&2; exit 1; }
	@$(MAKE) ai-import-source-check
	@$(MAKE) ai-require-secrets ai-managed-directory ai-managed-key-check

ai-import-preview: ai-import-require
	@COMPOSE_PROFILES='$(UP_PROFILES)' $(BIND_FILES) api -- $(AI_IMPORT_COMPOSE)
	COMPOSE_PROFILES=$(UP_PROFILES) $(AI_IMPORT_COMPOSE) run --rm --no-deps -T api -ai-import=preview

ai-import-check: ai-import-require
	@COMPOSE_PROFILES='$(UP_PROFILES)' $(BIND_FILES) api -- $(AI_IMPORT_COMPOSE)
	COMPOSE_PROFILES=$(UP_PROFILES) $(AI_IMPORT_COMPOSE) run --rm --no-deps -T api -ai-import=check

ai-import: ai-import-require
	@COMPOSE_PROFILES='$(UP_PROFILES)' $(BIND_FILES) api -- $(AI_IMPORT_COMPOSE)
	COMPOSE_PROFILES=$(UP_PROFILES) $(AI_IMPORT_COMPOSE) run --rm --no-deps -T api -ai-import=$(if $(filter 1,$(AI_IMPORT_DRAFT_ONLY)),draft,apply) -ai-import-review="$$AI_IMPORT_REVIEW"

ai-unresolved: ai-require-enabled ai-require-file ai-require-secrets
	@COMPOSE_PROFILES='$(UP_PROFILES)' $(BIND_FILES) migrate -- $(COMPOSE)
	COMPOSE_PROFILES=$(UP_PROFILES) $(COMPOSE) run --rm --no-deps migrate -budget-unresolved

ifneq ($(CHECK),1)
ifeq ($(IMPORT_AI),auto)
ai-up: ai-require-enabled
	@set -eu; $(resolve-ai-import); \
	  $(MAKE) IMPORT_AI="$$import" ai-up
else ifeq ($(INIT_KEY),1)
ai-up: ai-require-enabled
	$(check-ai-import-mode)
	@$(MAKE) INIT_KEY=0 ai-managed-key-init-existing
	@$(MAKE) INIT_KEY=0 IMPORT_AI='$(IMPORT_AI)' ai-up
else
ai-up: ai-require-enabled
	$(check-ai-import-mode)
	$(GATE_AI)
	$(if $(BOOTSTRAP_RECORDED),@$(MAKE) bootstrap-check)
	@$(MAKE) ai-managed-key-check
	@$(MAKE) ai-preflight
	@$(MAKE) ai-check
	# Apply AI state explicitly on the running infrastructure, before recreating roles.
	COMPOSE_PROFILES=$(UP_PROFILES) $(COMPOSE) run --rm --no-deps -T migrate
	@$(MAKE) IMPORT_AI='$(IMPORT_AI)' ai-check-initial-import
	@if $(MAKE) ai-recreate; then :; else $(AI_RECOVER); fi
	@$(MAKE) IMPORT_AI='$(IMPORT_AI)' ai-ensure-initial-release
endif
endif

ifneq ($(CHECK),1)
ai-recreate: ai-require-enabled
	$(GATE_AI)
	@$(MAKE) ai-managed-key-check
	@COMPOSE_PROFILES='$(UP_PROFILES)' $(BIND_FILES) -- $(COMPOSE)
	COMPOSE_PROFILES=$(UP_PROFILES) $(COMPOSE) up -d --build $(DEPLOY_WAIT) --no-deps --force-recreate api worker-embedding worker-attributes worker-vision
	@$(AI_NOTE)
endif

ifneq ($(CHECK),1)
ai-down: ai-require-enabled
	$(GATE_CORE)
	@$(MAKE) core-up
	@echo "ai: running core is now AI-disabled. Set BOOELUO_AI_ENABLED=false in .env to keep it disabled on the next compose-up."
endif

# Local infrastructure bootstrap (deploy/bootstrap.sh, docs/operations.md):
#   make bootstrap-plan [POSTGRES_INSTANCES=0|1|2] [NATS_INSTANCES=0|1]
#   make bootstrap      [POSTGRES_INSTANCES=0|1|2] [NATS_INSTANCES=0|1]
# Counts are local servers (default 1/1): validated first, then a redacted
# plan is printed; bootstrap creates missing secrets (never rotates them),
# starts only the selected PostgreSQL/NATS servers, waits until healthy and
# records the topology in $(BOOTSTRAP_STATE). Precedence: make command line >
# environment > recorded state > default; .env is not read for counts.
# A count change against the recorded state or existing volumes is refused
# unless BOOTSTRAP_TRANSITION=1 (no data is migrated or deleted).
bootstrap-plan:
	@$(BOOTSTRAP) plan

ifneq ($(CHECK),1)
bootstrap:
	@$(BOOTSTRAP) apply
endif

# Explicit recovery of a failed first bootstrap (no recorded state). The
# operator authorizes recreation of the selected infrastructure containers
# and idempotent local role provisioning, never volume removal or adoption.
ifneq ($(CHECK),1)
bootstrap-recover:
	@BOOTSTRAP_RECOVER=1 $(BOOTSTRAP) apply
endif

bootstrap-check:
	@$(BOOTSTRAP) check
	@if [ '$(COMPOSE_PROFILES)' != '$(RECORDED_PROFILES)' ]; then echo "bootstrap: warning: explicit COMPOSE_PROFILES='$(COMPOSE_PROFILES)' differs from the recorded profiles '$(RECORDED_PROFILES)'"; fi

# Storage ingestion worker (Compose profile `ingestion`, opt-in;
# docs/operations.md#storage-ingestion). Starts worker-ingestion (and its
# dependency migrate) next to the running stack, with the Booru overlay
# deploy/compose.booru.yaml so the moebooru service and the
# moebooru_service_api_key secret are defined: run `make booru-up` first
# (docs/booru.md). Uses the recorded/explicit infrastructure profiles plus
# booru,ingestion. ingestion-down stops and removes only worker-ingestion.
ifneq ($(CHECK),1)
ingestion-up:
	$(GATE_INGESTION)
	@COMPOSE_PROFILES='$(call BOORU_PROFILES,booru$(comma)ingestion)' $(BIND_FILES) -- env $(BOORU_COMPOSE)
	@test -s '$(SECRETS_DIR)/moebooru_service_api_key' || { echo "ingestion: $(SECRETS_DIR)/moebooru_service_api_key is missing (make booru-secrets-init, docs/booru.md)"; exit 1; }
	@$(PREPARE_SERVICE_KEY)
	@$(PREPARE_OPTIONAL_SECRETS)
	COMPOSE_PROFILES='$(call BOORU_PROFILES,booru$(comma)ingestion)' bash deploy/ingestion-start.sh '$(DEPLOY_WAIT_TIMEOUT)' -- env $(BOORU_COMPOSE)
endif

# Process readiness intentionally tolerates scanner/Booru outages. This
# explicit read-only feature probe reports degraded dependencies separately.
.PHONY: ingestion-check metadata-check
ingestion-check:
	COMPOSE_PROFILES='$(call BOORU_PROFILES,booru$(comma)ingestion)' $(BOORU_COMPOSE) exec -T worker-ingestion /app -feature-check

ifneq ($(CHECK),1)
ingestion-down:
	$(GATE_INGESTION)
	COMPOSE_PROFILES='$(call BOORU_PROFILES,booru$(comma)ingestion)' $(BOORU_COMPOSE) rm -s -f worker-ingestion clamav
endif

# Source metadata worker (Compose profile `metadata`, opt-in;
# docs/operations.md#source-metadata). Starts worker-metadata (and its
# dependency migrate) next to the running stack, with the Booru overlay like
# ingestion-up (run `make booru-up` first). It reads the metadata of posts
# that worker-ingestion stored (plan p1-storage-v2) and of explicit refreshes;
# it never uploads. Uses the recorded/explicit infrastructure profiles plus
# booru,metadata. metadata-down stops and removes only worker-metadata.
ifneq ($(CHECK),1)
metadata-up:
	$(GATE_METADATA)
	@COMPOSE_PROFILES='$(call BOORU_PROFILES,booru$(comma)metadata)' $(BIND_FILES) -- env $(BOORU_COMPOSE)
	@test -s '$(SECRETS_DIR)/moebooru_service_api_key' || { echo "metadata: $(SECRETS_DIR)/moebooru_service_api_key is missing (make booru-secrets-init, docs/booru.md)"; exit 1; }
	@$(PREPARE_SERVICE_KEY)
	@$(PREPARE_OPTIONAL_SECRETS)
	COMPOSE_PROFILES='$(call BOORU_PROFILES,booru$(comma)metadata)' $(BOORU_COMPOSE) up -d --build $(DEPLOY_WAIT) worker-metadata
endif

metadata-check:
	COMPOSE_PROFILES='$(call BOORU_PROFILES,booru$(comma)metadata)' $(BOORU_COMPOSE) exec -T worker-metadata /app -feature-check

ifneq ($(CHECK),1)
metadata-down:
	$(GATE_METADATA)
	COMPOSE_PROFILES='$(call BOORU_PROFILES,booru$(comma)metadata)' $(BOORU_COMPOSE) rm -s -f worker-metadata
endif

# Keep the old target name, but use the same validated activation path.
# Semantic workers alone are not enough: API and embedding must agree.
ifneq ($(CHECK),1)
semantic-up: ai-up
endif

ifneq ($(CHECK),1)
semantic-down: core-stop-semantic
	@echo "ai: semantic workers stopped; use make core-up or make ai-down to disable provider calls in API/embedding too."
endif

# Acceptance tests (tests/acceptance, docs/acceptance.md). Every target
# requires an explicit test project name, BOOELUO_ACC_PROJECT=booeluo-acc-<name>
# (the scripts refuse anything else), and touches only that project's
# containers and volumes.
#
# acceptance: Compose stack in the normal environment (service DNS, engine
# health checks, `up --wait`): build, start, end-to-end check, restart,
# check again, then remove the test project with its volumes.
acceptance:
	@test -n "$$BOOELUO_ACC_PROJECT" || { echo "BOOELUO_ACC_PROJECT=booeluo-acc-<name> is required"; exit 1; }
	BOOELUO_ACC_MODE=normal BOOELUO_ACC_COMPOSE="$${BOOELUO_ACC_COMPOSE:-$(CONTAINER_ENGINE) compose}" tests/acceptance/stack.sh run

# acceptance-isolated: the same in an environment without container DNS or
# health check scheduling (host networking + loopback ports, health checks
# run by the script; tests/acceptance/compose.isolated.yaml).
acceptance-isolated:
	@test -n "$$BOOELUO_ACC_PROJECT" || { echo "BOOELUO_ACC_PROJECT=booeluo-acc-<name> is required"; exit 1; }
	BOOELUO_ACC_MODE=isolated BOOELUO_ACC_COMPOSE="$${BOOELUO_ACC_COMPOSE:-$(CONTAINER_ENGINE) compose}" tests/acceptance/stack.sh run

# test-acceptance: process-level fault injection (built role binaries against
# a dedicated PostgreSQL and NATS container pair named <project>-pg and
# <project>-nats, removed afterwards). Never shares a broker with
# test-integration or test-e2e. RUN=<regexp> selects scenarios.
test-acceptance:
	@test -n "$$BOOELUO_ACC_PROJECT" || { echo "BOOELUO_ACC_PROJECT=booeluo-acc-<name> is required"; exit 1; }
	BOOELUO_ACC_ENGINE="$${BOOELUO_ACC_ENGINE:-$(CONTAINER_ENGINE)}" tests/acceptance/faults.sh '$(or $(RUN),^TestAcc)'

# test-storage-acceptance: storage fault matrix (tests/acceptance/STORAGE.md):
# role binaries incl. worker-ingestion and worker-metadata as processes
# against a dedicated PostgreSQL/NATS pair and a disposable Moebooru (image
# from booru-image, tag BOOELUO_ACC_MOEBOORU_IMAGE_TAG, default the booru.mk
# tag), all removed afterwards. RUN=<regexp> selects scenarios.
test-storage-acceptance:
	@test -n "$$BOOELUO_ACC_PROJECT" || { echo "BOOELUO_ACC_PROJECT=booeluo-acc-<name> is required"; exit 1; }
	BOOELUO_ACC_ENGINE="$${BOOELUO_ACC_ENGINE:-$(CONTAINER_ENGINE)}" \
	BOOELUO_ACC_MOEBOORU_IMAGE_TAG="$${BOOELUO_ACC_MOEBOORU_IMAGE_TAG:-$(MOEBOORU_IMAGE_TAG)}" \
	  tests/acceptance/storage.sh run '$(or $(RUN),^TestAccStorage)'

# acceptance-topology: POSTGRES_INSTANCES x NATS_INSTANCES matrix in
# disposable Compose projects (tests/topology/topology.sh); TOPO_PREFIX
# (booeluo-[acc-]<name>) is required, TOPO_CASES selects cases.
acceptance-topology:
	@test -n "$$TOPO_PREFIX" || { echo "TOPO_PREFIX=booeluo-[acc-]<name> is required"; exit 1; }
	CONTAINER_ENGINE=$(CONTAINER_ENGINE) TOPO_MOEBOORU_IMAGE_TAG="$${TOPO_MOEBOORU_IMAGE_TAG:-$(MOEBOORU_IMAGE_TAG)}" \
	  tests/topology/topology.sh run

# acceptance-tlsauth: PostgreSQL/NATS TLS and authentication failure paths
# (tests/topology/tlsauth.sh): migrate and outbox against disposable TLS
# servers with disposable certificates; CASES=<names> selects cases.
acceptance-tlsauth:
	@test -n "$$TLSAUTH_PREFIX" || { echo "TLSAUTH_PREFIX=booeluo-tlsauth-<name> is required"; exit 1; }
	CONTAINER_ENGINE=$(CONTAINER_ENGINE) tests/topology/tlsauth.sh run $(CASES)

# Processing PostgreSQL privilege model (db-provision, legacy overlay); it
# extends COMPOSE and compose-up, so it is included last.
include deploy/postgres/processing.mk

# Booru (Moebooru) deployment targets (opt-in Compose overlay
# deploy/compose.booru.yaml; docs/booru.md). Uses the variables above.
include deploy/moebooru/booru.mk

# Coordinated backup and restore into a new project (deploy/backup/README.md,
# docs/operations.md#backup-and-restore).
include deploy/backup/backup.mk
compose-config: booru-compose-config

# Operator lifecycle; reuse the above service and backup entry points.
include deploy/lifecycle.mk
include deploy/deployment-check.mk
include deploy/quadlet.mk

# ---- Web UI (web/; React + TypeScript + Vite, pnpm). docs/ui-development.md.
# web-e2e runs Playwright against a running API (default the local mock
# stack on 127.0.0.1:55760); tokens are read at run time from the files named
# by BOOELUO_E2E_CLIENT_TOKEN_FILE / BOOELUO_E2E_ADMIN_TOKEN_FILE.
PNPM ?= pnpm
.PHONY: web-install web-build web-test web-e2e
web-install:
	cd web && $(PNPM) install --frozen-lockfile
web-build:
	cd web && $(PNPM) run build
web-test:
	cd web && $(PNPM) run typecheck && $(PNPM) run lint && $(PNPM) run test
web-e2e:
	cd web && $(PNPM) run e2e
