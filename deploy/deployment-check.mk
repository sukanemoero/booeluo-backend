# Shared read-only preflight. Included after the existing deployment fragments.
CHECK ?= 0
ifneq ($(CHECK),0)
ifneq ($(CHECK),1)
$(error CHECK must be 0 or 1)
endif
endif

# Do not allow an unsupported goal to execute in check-only mode, including
# combinations with otherwise valid deployment goals and implicit default goals.
DEPLOY_CHECK_GOALS := bootstrap bootstrap-recover compose-up core-up compose-down core-stop-semantic ai-start-configured ai-up ai-recreate ai-down ingestion-up ingestion-down metadata-up metadata-down semantic-up semantic-down processing-db-provision booru-image booru-provision booru-up booru-down install up down restart sync upgrade start stop rebuild redeploy reset cleanup backup restore
ifeq ($(CHECK),1)
ifeq ($(strip $(MAKECMDGOALS)),)
$(error CHECK=1 requires an explicit supported target; see make help)
endif
ifneq ($(strip $(filter-out $(DEPLOY_CHECK_GOALS),$(MAKECMDGOALS))),)
$(error CHECK=1 unsupported for $(filter-out $(DEPLOY_CHECK_GOALS),$(MAKECMDGOALS)); no operation executed)
endif
endif

# IMPORT_AI is invocation-scoped. Validate the mode before starting
# anything; updates/restarts are separate from first initialization.
define check-ai-import-mode
$(if $(and $(filter auto,$(IMPORT_AI)),$(filter compose-up,$@)),@echo 'IMPORT_AI=auto is for install/up/ai-up; use make ai-up for automatic first import.' >&2; exit 1)
$(if $(filter 1,$(IMPORT_AI)),@test '$(AI_ON):$(AI_MODE)' = 'true:managed' || { echo 'IMPORT_AI=1 requires enabled Managed AI (BOOELUO_AI_ENABLED=true, BOOELUO_AI_MODE=managed).' >&2; exit 1; })
endef
# Resolve the optional source exactly once at an explicit install or ai-up
# entry. Presence is not validation: the existing DB-owned active/candidate
# checks and mounted-source validation are mandatory before publication.
# A dangling symlink or a directory at the source path is not "absent".
define resolve-ai-import
import='$(IMPORT_AI)'; \
if [ "$$import" = auto ]; then \
  import=0; \
  if [ '$(AI_ON):$(AI_MODE)' = true:managed ]; then \
    if [ -e '$(AI_CONFIG_HOST)' ] || [ -L '$(AI_CONFIG_HOST)' ]; then \
      import=1; echo 'ai-import: auto selected first-release check (source present).' >&2; \
    else \
      echo 'ai-import: no provider source; Registry unchanged.' >&2; \
    fi; \
  fi; \
fi
endef

# Keep the diagnostic in a shell conditional: a literal comma inside a Make
# if-function argument splits its branches even when shell-quoted.
define reject-ai-import-update
@if [ '$(IMPORT_AI)' != 0 ]; then echo 'IMPORT_AI=$(IMPORT_AI) is for initial install/up/ai-up, not rebuild/restart/sync. Initialize separately with make ai-up.' >&2; exit 1; fi
endef

# env accepts the existing Compose prefix, including Booru's env assignments,
# without eval. Use the exact profile/overlay family selected by the operation.
define deploy-gate
	@bash deploy/deployment-check.sh '$@' '$(CONTAINER_ENGINE)' '$(GO)' '$(3)' '$(4)' -- env COMPOSE_PROFILES='$(2)' $(1)
endef
GATE_CORE = $(call deploy-gate,$(CORE_COMPOSE),$(CORE_PROFILES),pin,wait)
GATE_AI = $(call deploy-gate,$(COMPOSE),$(UP_PROFILES),pin,wait)
GATE_BOORU = $(call deploy-gate,$(BOORU_COMPOSE),$(call BOORU_PROFILES,booru),none,wait)
GATE_PROVISION = $(call deploy-gate,$(BOORU_PROVISION_ENV) $(BOORU_COMPOSE),$(call BOORU_PROFILES,booru-provision),none,wait)
GATE_INGESTION = $(call deploy-gate,$(BOORU_COMPOSE),$(call BOORU_PROFILES,booru$(comma)ingestion),pin,wait)
GATE_METADATA = $(call deploy-gate,$(BOORU_COMPOSE),$(call BOORU_PROFILES,booru$(comma)metadata),pin,wait)
GATE_LIBRARY = $(call deploy-gate,$(LIBRARY_COMPOSE),$(LIBRARY_PROFILES),pin,wait)
GATE_CONTROL = $(call deploy-gate,$(LIBRARY_COMPOSE),$(LIBRARY_PROFILES),none,query)
GATE_HOST = $(call deploy-gate,$(CORE_COMPOSE),$(CORE_PROFILES),host,query)
GATE_DB = $(call deploy-gate,$(CORE_COMPOSE),$(COMPOSE_PROFILES),none,query)
GATE_CORE_CONTROL = $(call deploy-gate,$(CORE_COMPOSE),$(CORE_SEMANTIC_PROFILES),none,query)

# Read-only prerequisite inspection. Never use the existing 'prepare' command
# here: it can chmod/relabel files, and some *-preflight targets create secrets
# or transient containers. Missing application secrets on a fresh install
# are handled by the existing install-plan/bootstrap-plan instead.
define require-secret-files
	@set -e; for f in $(1); do \
	  test -f '$(SECRETS_DIR)'/$$f && test -r '$(SECRETS_DIR)'/$$f && test -s '$(SECRETS_DIR)'/$$f || { \
	    echo "[FAIL] SEC-001 Missing, empty or unreadable secret: $$f; restore it or follow the installation guide." >&2; exit 1; }; \
	done; echo '[PASS] SEC-001 Required secret files present (contents not read).'
endef
define require-library-scope
	@test -z '$(SERVICE)' || { echo '[FAIL] LIFE-004 This operation manages the complete library; omit SERVICE.' >&2; exit 1; }
endef
define check-complete
	@echo 'CHECK ONLY: $@ not executed. No containers, images, volumes, secrets or database state were changed. Live checks were not run.'
endef

.PHONY: help help-advanced
help:
	@printf '%s\n' 'booeluo deployment and operations' \
	  '  make install CHECK=1                         review fresh installation' \
	  '  make install INSTALL_CONFIRM=1               install and verify' \
	  '  make install RESUME=1 CHECK=1                review interrupted journaled installation' \
	  '  make install RESUME=1 INSTALL_CONFIRM=1      resume and verify' \
	  '  make up / down / restart / redeploy          ordinary library lifecycle' \
	  '  make sync CHECK=1                            review runtime image pins and update plan' \
	  '  make sync SYNC_CONFIRM=1                     pull pinned images, rebuild, restart and migrate' \
	  '  make status / logs SERVICE=api / verify      status, logs, dependency probes' \
	  '  make tls-status / tls-export                 inspect ingress or export public CA only' \
	  '  make ai-up / ai-down / ai-status             AI-only lifecycle' \
	  '  make ai-up INIT_KEY=1                        first enable on installed library' \
	  '  IMPORT_AI=auto|0|1                           auto on install/ai-up; skip or require first import' \
	  '  make backup / restore                       separate data-protection operations' \
	  '  CHECK=1                                     read-only plan for supported operations' \
	  '  POSTGRES_INSTANCES=1|2 NATS_INSTANCES=1       bundled install topology' \
	  '  CONTAINER_ENGINE=podman|docker               make > shell > .env > podman' \
	  '  COMPOSE_PROVIDER=auto|docker-compose|podman-compose (Podman only for native)' \
	  '  make compose-provider                       show selected provider family' \
	  '  make help-advanced                          component, recovery and developer targets'

help-advanced:
	@printf '%s\n' 'advanced / compatibility targets (see docs/operations.md)' \
	  '  doctor / install-plan / bootstrap / bootstrap-plan / bootstrap-recover' \
	  '  application-secrets-init / booru-secrets-init / ai-managed-key-init' \
	  '  compose-up / core-up / booru-image / booru-plan / booru-provision / booru-up' \
	  '  ingestion-up / metadata-up / ingestion-check / metadata-check' \
	  '  ai-check (deep one-shot validation) / ai-import-check / ai-import-preview / ai-import' \
	  '  ai-managed-key-init-existing (compatibility: initialize only)' \
	  '  start / stop / restart SERVICE=name / rebuild / stats / status FORMAT=json' \
	  '  backup-secrets / backup-verify / restore-verify (see backup guide)' \
	  '  reset CHECK=1 / cleanup CHECK=1 (destructive apply disabled)' \
	  '  container-engine / check / test-deployment / test-deployment-live / test-deployment-stack'

ifeq ($(CHECK),1)
.PHONY: $(DEPLOY_CHECK_GOALS)
bootstrap bootstrap-recover:
	@$(if $(filter bootstrap-recover,$@),BOOTSTRAP_RECOVER=1 )$(BOOTSTRAP) validate
	$(check-complete)

compose-up core-up:
	$(if $(filter compose-up,$@),$(check-ai-import-mode))
	$(GATE_CORE)
	$(if $(BOOTSTRAP_RECORDED),@$(MAKE) CHECK=0 bootstrap-check)
	$(call require-secret-files,$(CORE_REQUIRED_SECRETS))
	$(if $(and $(filter compose-up,$@),$(AI_ON)),$(GATE_AI))
	$(if $(and $(filter compose-up,$@),$(AI_ON)),@$(MAKE) CHECK=0 ai-require-file)
	$(check-complete)

ai-start-configured ai-up ai-recreate semantic-up:
	$(check-ai-import-mode)
	@$(MAKE) CHECK=0 INIT_KEY=0 ai-require-enabled ai-require-file
	$(GATE_AI)
	$(call require-secret-files,$(CORE_REQUIRED_SECRETS) $(DEPLOY_APP_SECRETS))
	$(if $(filter legacy,$(AI_MODE)),@test -d '$(AI_SECRETS_HOST)' || { echo '[FAIL] AI-001 Provider key directory missing.' >&2; exit 1; })
	$(if $(filter 1,$(INIT_KEY)),@$(MAKE) CHECK=0 INIT_KEY=0 ai-managed-key-init-plan,$(if $(filter managed,$(AI_MODE)),@$(MAKE) CHECK=0 INIT_KEY=0 ai-managed-key-check))
	$(if $(BOOTSTRAP_RECORDED),@$(MAKE) CHECK=0 INIT_KEY=0 bootstrap-check)
	$(if $(filter ai-up,$@),@set -eu; $(resolve-ai-import); if [ "$$import" = 1 ]; then echo 'ai-import: apply will inspect the active Registry and validate the source only if initial import is pending.'; else echo 'ai-import: no initial import planned.'; fi)
	$(check-complete)

ai-down core-stop-semantic semantic-down compose-down:
	$(GATE_CORE_CONTROL)
	$(check-complete)

booru-image:
	$(GATE_BOORU)
	$(check-complete)

booru-provision:
	$(GATE_PROVISION)
	@$(MAKE) CHECK=0 booru-require-admin booru-image-check
	$(call require-secret-files,moebooru_owner_password moebooru_app_password)
	$(check-complete)

booru-up:
	$(GATE_BOORU)
	@$(MAKE) CHECK=0 booru-image-check
	$(call require-secret-files,$(BOORU_SECRETS))
	$(check-complete)

booru-down:
	$(GATE_BOORU)
	$(check-complete)

processing-db-provision:
	$(GATE_DB)
	$(call require-secret-files,postgres_password)
	@echo 'Role secrets absent on a fresh provisioning will be created only during apply.'
	$(check-complete)

ingestion-up:
	$(GATE_INGESTION)
	$(call require-secret-files,moebooru_service_api_key)
	$(check-complete)

metadata-up:
	$(GATE_METADATA)
	$(call require-secret-files,moebooru_service_api_key)
	$(check-complete)

ingestion-down:
	$(GATE_INGESTION)
	$(check-complete)

metadata-down:
	$(GATE_METADATA)
	$(check-complete)

install:
	@$(MAKE) CHECK=0 IMPORT_AI='$(IMPORT_AI)' install-plan
	$(check-complete)

backup restore:
	@$(MAKE) CHECK=0 $@-plan
	@echo 'CHECK ONLY: $@ not applied. Only the existing read-only backup/restore planner ran.'

up sync upgrade redeploy:
	$(if $(filter up,$@),$(check-ai-import-mode),$(reject-ai-import-update))
	$(if $(filter sync upgrade redeploy,$@),$(require-library-scope))
	$(GATE_LIBRARY)
	@$(MAKE) CHECK=0 library-existing-plan
	$(if $(AI_ON),$(GATE_AI))
	$(if $(AI_ON),@$(MAKE) CHECK=0 ai-require-file)
	$(if $(and $(AI_ON),$(filter legacy,$(AI_MODE))),@test -d '$(AI_SECRETS_HOST)' || { echo '[FAIL] AI-001 Provider key directory missing.' >&2; exit 1; })
	$(if $(and $(filter up,$@),$(filter auto 1,$(IMPORT_AI))),@set -eu; $(resolve-ai-import); if [ "$$import" = 1 ]; then echo 'Initial import will check the actual active pointer after migrations; legacy source is needed only if active=0.'; fi)
	$(if $(filter up,$@),@$(MAKE) CHECK=0 booru-image-check)
	$(if $(filter sync upgrade,$@),@$(call SYNC_IMAGES,plan))
	$(check-complete)

down:
	$(GATE_CONTROL)
	@$(MAKE) CHECK=0 library-guard GUARD_MODE=scope
	$(check-complete)

start stop restart:
	$(if $(filter restart,$@),$(reject-ai-import-update))
	$(GATE_CONTROL)
	@$(MAKE) CHECK=0 library-guard GUARD_MODE=scope
	$(if $(and $(filter restart,$@),$(if $(SERVICE),,1)),@$(MAKE) CHECK=0 library-existing-plan,@bash deploy/lifecycle-control.sh plan-$(if $(filter restart,$@),restart,$@) '$(SERVICE)' '$(AI_ENABLED)' -- env $(LIBRARY_COMPOSE))
	$(check-complete)

rebuild:
	$(require-library-scope)
	$(GATE_LIBRARY)
	@$(MAKE) CHECK=0 library-guard GUARD_MODE=scope
	@echo 'Rebuild images only; no containers or volumes removed. Moebooru and Processing images are rebuilt by make rebuild.'
	$(check-complete)

reset cleanup:
	$(require-library-scope)
	$(GATE_CONTROL)
	@$(MAKE) CHECK=0 library-destructive-plan
	@echo '$@: destructive apply is disabled pending dedicated live acceptance and backup/restore verification.'
	$(check-complete)
endif
