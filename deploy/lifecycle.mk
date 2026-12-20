# Operator entry points for a complete local/library deployment. Included
# after the individual service and backup fragments; no duplicate provisioner.
# The old targets remain available for advanced topologies and recovery.
LIBRARY_PROFILES = bundled-postgres,bundled-postgres-booru,bundled-nats,booru,ingestion,metadata,semantic,provision,booru-provision
LIBRARY_COMPOSE = COMPOSE_PROFILES='$(LIBRARY_PROFILES)' $(BOORU_PROVISION_ENV) $(BOORU_COMPOSE)
SYNC_IMAGES = bash deploy/sync-images.sh $(1) '$(CONTAINER_ENGINE)' '$(RECORDED_PROFILES)' -- env $(LIBRARY_COMPOSE)
INSTALL_PG = $(or $(POSTGRES_INSTANCES),1)
INSTALL_NATS = $(or $(NATS_INSTANCES),1)
INSTALL_SERVER = $(if $(filter 2,$(INSTALL_PG)),postgres-booru,postgres)
INSTALL_AI_PROFILES = bundled-postgres$(if $(filter 2,$(INSTALL_PG)),$(comma)bundled-postgres-booru)$(comma)bundled-nats$(comma)semantic
LOG_TAIL ?= 100
RESUME ?= 0
INSTALL_VERIFY_TIMEOUT ?= $(or $(DEPLOY_WAIT_TIMEOUT),300)

# The rendered model can contain private settings. Never print it or store it
# in an artifact. mktemp creates a private file; cleanup also on failure.
# The guard inspects the exact effective project and volume names.
.PHONY: library-guard library-existing library-existing-plan library-start library-fresh library-install-options library-destructive-plan library-install-project library-install-provider library-provider-guard library-install-complete library-install-secrets
library-guard: library-provider-guard
	@set -eu; umask 077; model=$$(mktemp); trap 'rm -f -- "$$model"' EXIT; \
	  bash deploy/compose-model.sh render -- env $(LIBRARY_COMPOSE) >"$$model"; \
	  bash deploy/lifecycle-guard.sh '$(GUARD_MODE)' '$(CONTAINER_ENGINE)' '$(BOOTSTRAP_STATE)' '$(SECRETS_DIR)' '$(INSTALL_PG)' "$$model"

# Only the project name leaves the private model renderer.
library-install-project:
	@set -eu; umask 077; model=$$(mktemp); trap 'rm -f -- "$$model"' EXIT; \
	  bash deploy/compose-model.sh render -- env $(LIBRARY_COMPOSE) >"$$model"; \
	  jq -er '.name | select(type == "string" and test("^[a-z0-9][a-z0-9_-]*$$"))' "$$model"

library-install-provider:
	$(if $(filter podman,$(notdir $(CONTAINER_ENGINE))),@bash deploy/compose-compat.sh $(CONTAINER_ENGINE) compose provider,@printf '%s\n' docker-compose)

# Bind the new journal to its provider even for stop/status/scope operations.
library-provider-guard:
	@set -eu; f='$(BOOTSTRAP_STATE).install'; \
	  if [ -e "$$f" ] || [ -L "$$f" ]; then \
	    test -f "$$f" && test ! -L "$$f" && jq -e '.version == 1 and (.context | type == "object")' "$$f" >/dev/null || { echo 'library: invalid installation journal' >&2; exit 1; }; \
	    recorded=$$(jq -r '.context.provider // "docker-compose"' "$$f"); \
	    current=$$($(MAKE) -s --no-print-directory library-install-provider); \
	    test "$$current" = "$$recorded" || { echo 'library: Compose provider differs from the installation journal; select the original provider' >&2; exit 1; }; \
	  fi

# An older, fully installed library may have only bootstrap state. Never
# let an incomplete new installer journal be treated as an installed library.
library-install-complete:
	@set -eu; f='$(BOOTSTRAP_STATE).install'; \
	  if [ -e "$$f" ] || [ -L "$$f" ]; then \
	    test -f "$$f" && test ! -L "$$f" && jq -e '.version == 1 and .phase == 10' "$$f" >/dev/null || \
	      { echo 'library: installation incomplete or journal invalid; review make install RESUME=1 CHECK=1' >&2; exit 1; }; \
	    recorded=$$(jq -r '.context.provider // "docker-compose"' "$$f"); \
	    current=$$($(MAKE) -s --no-print-directory library-install-provider); \
	    test "$$current" = "$$recorded" || { echo 'library: Compose provider differs from the installation journal; select the original provider' >&2; exit 1; }; \
	  fi

library-install-secrets:
	$(call require-secret-files,$(sort $(CORE_REQUIRED_SECRETS) $(DEPLOY_APP_SECRETS) $(BOORU_SECRETS)))
	$(if $(and $(AI_ON),$(filter managed,$(AI_MODE))),@$(MAKE) ai-managed-key-check)

library-install-options:
	$(check-ai-import-mode)
	@echo 'install-plan: effective AI enabled=$(if $(AI_ON),true,false) mode=$(AI_MODE)'
	$(if $(filter 1,$(IMPORT_AI)),@test '$(AI_MASTER_KEY_PATH)' = /run/secrets/ai-managed/master.key || { echo 'install: IMPORT_AI=1 requires BOOELUO_AI_MASTER_KEY_FILE=/run/secrets/ai-managed/master.key in deploy/.env for the guarded fresh installer. For a custom credential authority use the granular guide.' >&2; exit 1; })
	$(if $(filter 1,$(IMPORT_AI)),@$(MAKE) ai-import-source-check)
	$(if $(and $(AI_ON),$(filter managed,$(AI_MODE))),@bash deploy/ai-managed-key-check.sh '$(SECRETS_DIR)/ai-managed' '$(AI_MASTER_KEY_PATH)' fresh-plan)
	$(if $(and $(AI_ON),$(filter legacy,$(AI_MODE))),@$(MAKE) ai-require-file)
	@case '$(INSTALL_PG):$(INSTALL_NATS)' in 1:1|2:1) ;; *) echo 'install: use the granular installation guide for external PostgreSQL/NATS' >&2; exit 1;; esac
	@if [ '$(origin COMPOSE)' = 'command line' ] || [ '$(origin COMPOSE)' = environment ]; then echo 'install: custom COMPOSE commands require the granular guide' >&2; exit 1; fi
	@test -z '$(COMPOSE_OVERRIDE)' || { echo 'install: local Compose overrides require the granular installation guide' >&2; exit 1; }
	@test '$(BOOELUO_LEGACY_SUPERUSER)' != 1 && test '$(BOOTSTRAP_TRANSITION)' != 1 && test '$(BOOTSTRAP_RECOVER)' != 1 || { echo 'install: legacy, transition and recovery modes require the granular guide' >&2; exit 1; }
	@test '$(PROCESSING_DB_PREFLIGHT)' != 0 || { echo 'install: do not bypass the database preflight' >&2; exit 1; }
	$(if $(AI_ON),@COMPOSE_PROFILES='$(INSTALL_AI_PROFILES)' bash deploy/compose-model.sh render -- $(COMPOSE) >/dev/null)
	@if [ '$(origin BOORU_DB_SERVER)' = 'command line' ] || [ '$(origin BOORU_DB_SERVER)' = environment ]; then \
	  test '$(BOORU_DB_SERVER)' = '$(INSTALL_SERVER)' || { echo 'install: Booru must use the selected local database' >&2; exit 1; }; fi

library-fresh: library-install-options
	@$(MAKE) library-guard GUARD_MODE=fresh BOORU_DB_SERVER='$(INSTALL_SERVER)'

# No privileged provisioning or secret creation on an existing library.
# Also fail before touching services if an original/staging volume is absent.
library-existing-plan: library-install-complete
	@test -f '$(BOOTSTRAP_STATE)' || { echo 'up: no recorded topology; use make install CHECK=1 for a new library or the documented recovery procedure' >&2; exit 1; }
	@test '$(COMPOSE_PROFILES)' = '$(RECORDED_PROFILES)' || { echo 'up: use the recorded infrastructure profiles; unset a conflicting COMPOSE_PROFILES' >&2; exit 1; }
	@test '$(BOOTSTRAP_TRANSITION)' != 1 && test '$(BOOTSTRAP_RECOVER)' != 1 && test '$(BOOELUO_LEGACY_SUPERUSER)' != 1 || { echo 'up: legacy/transition/recovery must be run explicitly' >&2; exit 1; }
	@test '$(PROCESSING_DB_PREFLIGHT)' != 0 || { echo 'up: do not bypass the database preflight' >&2; exit 1; }
	@$(MAKE) library-guard GUARD_MODE=existing
	@$(MAKE) bootstrap-check
	$(if $(and $(AI_ON),$(filter managed,$(AI_MODE))),@$(MAKE) ai-managed-key-check)
	$(call require-secret-files,$(sort $(CORE_REQUIRED_SECRETS) $(DEPLOY_APP_SECRETS) $(BOORU_SECRETS)))

library-existing: library-existing-plan
	@$(SECRET_FILES) prepare '$(SECRETS_DIR)' $(sort $(CORE_REQUIRED_SECRETS) $(DEPLOY_APP_SECRETS) $(BOORU_SECRETS))

# Run storage before enabling optional AI. A failed AI activation is an error,
# not a successful full deployment; the base library remains available if
# recovery succeeded. Do not provision a database or select another plan.
library-start:
	@$(MAKE) core-up IMPORT_AI=0
	@$(MAKE) booru-up
	@$(MAKE) ingestion-up
	@$(MAKE) metadata-up
	$(if $(AI_ON),@$(MAKE) IMPORT_AI='$(IMPORT_AI)' ai-up)
	@$(MAKE) status
	@echo 'library: startup complete; run make verify for feature dependencies and the separate upload acceptance test.'

.PHONY: doctor install-plan install up down restart status logs verify sync upgrade
# Read-only diagnostics: no builds, pulls, secrets initialization or provider calls.
doctor:
	$(GATE_LIBRARY)
	$(if $(AI_ON),$(GATE_AI))
	@command -v jq >/dev/null || { echo 'doctor: jq is required for deployment diagnostics' >&2; exit 1; }
	@$(MAKE) library-guard GUARD_MODE=scope
	@$(MAKE) bootstrap-plan
	@$(MAKE) booru-plan $(if $(wildcard $(BOOTSTRAP_STATE)),,BOORU_DB_SERVER='$(INSTALL_SERVER)')
	@echo 'doctor: effective AI enabled=$(if $(AI_ON),true,false) mode=$(AI_MODE)'
	$(if $(and $(AI_ON),$(filter managed,$(AI_MODE))),@if [ -e '$(BOOTSTRAP_STATE)' ] || [ -L '$(BOOTSTRAP_STATE)' ]; then $(MAKE) ai-managed-key-check; else bash deploy/ai-managed-key-check.sh '$(SECRETS_DIR)/ai-managed' '$(AI_MASTER_KEY_PATH)' fresh-plan; fi)
	$(if $(and $(AI_ON),$(filter legacy,$(AI_MODE))),@$(MAKE) ai-require-file)
	@echo 'doctor: model and topology checks passed; this does not prove container or feature readiness.'

# The public CHECK=1 entry and the compatibility alias use the same planner.
define run-install
	+@set -eu; $(resolve-ai-import); \
	  bash deploy/install-lifecycle.sh '$(1)' '$(RESUME)' '$(BOOTSTRAP_STATE)' '$(CONTAINER_ENGINE)' '$(SECRETS_DIR)' '$(INSTALL_PG)' '$(INSTALL_NATS)' '$(if $(AI_ON),true,false)' '$(AI_MODE)' '$(AI_MASTER_KEY_PATH)' "$$import" '$(INSTALL_VERIFY_TIMEOUT)' '$(INSTALL_SERVER)' -- $(MAKE)
endef
install-plan:
	$(GATE_LIBRARY)
	$(call run-install,plan)

ifneq ($(CHECK),1)
install:
	@test '$(INSTALL_CONFIRM)' = 1 || { echo 'install: review make install CHECK=1, then run make install INSTALL_CONFIRM=1 (same topology/settings and RESUME option)' >&2; exit 1; }
	$(GATE_LIBRARY)
	$(call run-install,apply)
endif

ifneq ($(CHECK),1)
up:
	$(check-ai-import-mode)
	$(GATE_LIBRARY)
	@$(MAKE) library-existing
	@$(MAKE) booru-image-check
	@$(MAKE) library-start
endif

# Include all known profiles so disabling AI does not leave old semantic
# containers behind. Never remove volumes, images or unrelated orphans.
ifneq ($(CHECK),1)
down:
	$(GATE_CONTROL)
	@$(MAKE) library-guard GUARD_MODE=scope
	$(LIBRARY_COMPOSE) stop --timeout 60 ingress api coordinator outbox
	$(LIBRARY_COMPOSE) stop --timeout 60 worker-ingestion worker-metadata worker-attributes worker-vision worker-embedding
	$(LIBRARY_COMPOSE) down --timeout 60
endif

ifneq ($(CHECK),1)
restart:
	$(reject-ai-import-update)
ifneq ($(strip $(SERVICE)),)
	$(GATE_CONTROL)
	@$(MAKE) library-guard GUARD_MODE=scope
	@bash deploy/lifecycle-control.sh restart '$(SERVICE)' '$(AI_ENABLED)' -- env $(LIBRARY_COMPOSE)
else
	$(GATE_LIBRARY)
	@$(MAKE) library-existing
	@$(MAKE) booru-image-check
	@$(MAKE) down
	@$(MAKE) up
endif
endif

status:
	@$(MAKE) library-guard GUARD_MODE=scope >&2
ifeq ($(FORMAT),json)
	@set -e; umask 077; output=$(mktemp); trap 'rm -f -- "$output"' EXIT; \
	  $(LIBRARY_COMPOSE) ps -a --format json >"$output"; \
	  jq -es 'flatten | if all(.[]; type == "object" and (.Name | type == "string") and (.Service | type == "string")) then map({name:.Name,service:.Service,state:.State,health:.Health,exit_code:.ExitCode}) else error("unsupported Compose ps JSON format") end' "$output"
else
	$(LIBRARY_COMPOSE) ps -a
endif

logs:
	@$(MAKE) library-guard GUARD_MODE=scope
	@case '$(LOG_TAIL)' in ''|*[!0-9]*) echo 'LOG_TAIL must be a nonnegative integer' >&2; exit 1;; esac
	@case '$(SERVICE)' in -*|*[!a-zA-Z0-9_-]*) echo 'SERVICE must be a single Compose service name' >&2; exit 1;; esac
	$(LIBRARY_COMPOSE) logs --no-color --tail '$(LOG_TAIL)' $(SERVICE)

# Role readiness and dependency probes are read-only. Not a substitute for a
# real upload, scanner rejection test, provider request or restore drill.
verify:
	@$(MAKE) library-guard GUARD_MODE=scope
	@set -e; for role in api coordinator outbox worker-embedding; do \
	  $(LIBRARY_COMPOSE) exec -T "$$role" /app -healthcheck; done
	$(LIBRARY_COMPOSE) exec -T moebooru curl -fsS -o /dev/null --max-time 5 'http://127.0.0.1:3000/post.json?limit=1'
	@$(MAKE) ingestion-check
	@$(MAKE) metadata-check
	$(if $(AI_ON),$(LIBRARY_COMPOSE) exec -T worker-attributes /app -healthcheck)
	$(if $(AI_ON),$(LIBRARY_COMPOSE) exec -T worker-vision /app -healthcheck)
	$(if $(and $(AI_ON),$(filter managed,$(AI_MODE))),@$(MAKE) ai-status)
	@$(MAKE) tls-status
	@echo 'verify: selected role and feature probes passed; run end-to-end acceptance separately.'

# Synchronize the reviewed checkout and its exact upstream runtime image pins.
# Pull/build before downtime; stop ALL old roles before new migrations.
# No git pull, automatic pin changes, provisioning, rotation or volume removal.
ifneq ($(CHECK),1)
sync:
	$(reject-ai-import-update)
	$(require-library-scope)
	$(GATE_LIBRARY)
	@test '$(SYNC_CONFIRM)' = 1 || { echo 'sync: take and verify a backup, review release/image/migration notes and drain incompatible work, then set SYNC_CONFIRM=1' >&2; exit 1; }
	@$(MAKE) library-existing
	@$(call SYNC_IMAGES,pull)
	@$(MAKE) rebuild
	@$(MAKE) down
	@$(MAKE) IMPORT_AI=0 up

# Temporary backwards-compatible alias. New automation should use sync.
upgrade:
	@echo 'upgrade is deprecated; use make sync SYNC_CONFIRM=1' >&2
	@$(MAKE) sync SYNC_CONFIRM='$(or $(SYNC_CONFIRM),$(UPGRADE_CONFIRM))'
endif

# Non-destructive lifecycle helpers; keep the original whole-library restart
# semantics and use targeted restart for a single existing runtime service.
.PHONY: start stop rebuild redeploy reset cleanup stats
ifneq ($(CHECK),1)
start stop:
	$(GATE_CONTROL)
	@$(MAKE) library-guard GUARD_MODE=scope
	@bash deploy/lifecycle-control.sh '$@' '$(SERVICE)' '$(AI_ENABLED)' -- env $(LIBRARY_COMPOSE)

rebuild:
	$(require-library-scope)
	$(GATE_LIBRARY)
	@$(MAKE) library-guard GUARD_MODE=scope
	@$(MAKE) booru-image
	$(LIBRARY_COMPOSE) build migrate api coordinator outbox worker-embedding worker-ingestion worker-metadata $(if $(AI_ON),worker-attributes worker-vision)

redeploy:
	$(reject-ai-import-update)
	$(require-library-scope)
	@$(MAKE) redeploy CHECK=1
	@$(MAKE) library-existing
	@$(MAKE) rebuild
	@$(MAKE) down
	@$(MAKE) up

# Never ship a volume-deletion path without isolated live acceptance.
reset cleanup:
	@echo '$@: destructive apply is disabled. Review make $@ CHECK=1; preserve backups and volumes.' >&2
	@exit 1
endif

# Display only safe resource names. No model/env dump and no volume deletion.
library-destructive-plan:
	@$(MAKE) library-guard GUARD_MODE=scope
	@set -eu; umask 077; model=$$(mktemp); trap 'rm -f -- "$$model"' EXIT; \
	  bash deploy/compose-model.sh render -- env $(LIBRARY_COMPOSE) >"$$model"; \
	  jq -r '. as $$m | "Project: " + .name, (.volumes // {} | to_entries[] | "Volume: " + (.value.name // ($$m.name + "_" + .key)) + (if .value.external == true then " (external; protected)" else " (review ownership; protected)" end))' "$$model"
	$(LIBRARY_COMPOSE) ps -a
	@echo 'All volumes, secrets, external services and backups remain untouched.'

stats:
	@$(MAKE) library-guard GUARD_MODE=scope
	@case '$(SERVICE)' in -*|*[!a-zA-Z0-9_-]*) echo 'SERVICE must be a single Compose service name' >&2; exit 1;; esac
	@set -eu; ids=$($(LIBRARY_COMPOSE) ps -q $(SERVICE)); \
	  if [ -z "$$ids" ]; then echo 'No running project containers'; else $(CONTAINER_ENGINE) stats --no-stream $$ids; fi

# TLS helpers are read-only. Certificate renewal is Caddy's responsibility.
# No client-key issuer, enrollment API, new identity store or second lifecycle.
.PHONY: ingress-check tls-status tls-export
ingress-check:
	@bash deploy/caddy/check.sh -- env $(LIBRARY_COMPOSE)

tls-status tls-export:
	@bash deploy/caddy/inspect.sh '$@' -- env $(LIBRARY_COMPOSE)
