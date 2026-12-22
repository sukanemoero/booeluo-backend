# Rootless Podman + Quadlet lifecycle targets for integrated four-service
# deployments (R3 baseline). Provisioning and migration stay explicitly
# separate from routine startup (`quadlet-up`). Existing local Compose
# workflows remain preserved.
.PHONY: quadlet-build quadlet-render quadlet-install quadlet-uninstall quadlet-provision quadlet-migrate quadlet-up quadlet-down quadlet-restart quadlet-status quadlet-logs quadlet-test

BACKEND_LIFECYCLE_CMD := bash scripts/backend-lifecycle

quadlet-build:
	$(BACKEND_LIFECYCLE_CMD) build

quadlet-render:
	@test -n "$(QUADLET_OUT)" || { echo 'quadlet-render: set QUADLET_OUT=/path/to/empty-dir' >&2; exit 2; }
	$(BACKEND_LIFECYCLE_CMD) render "$(QUADLET_OUT)"

quadlet-install:
	@test -n "$(QUADLET_FROM)" || { echo 'quadlet-install: set QUADLET_FROM=/path/to/rendered-dir' >&2; exit 2; }
	$(BACKEND_LIFECYCLE_CMD) install-quadlets "$(QUADLET_FROM)"

quadlet-uninstall:
	$(BACKEND_LIFECYCLE_CMD) uninstall-quadlets

quadlet-provision:
	$(BACKEND_LIFECYCLE_CMD) provision

quadlet-migrate:
	$(BACKEND_LIFECYCLE_CMD) migrate

quadlet-up:
	$(BACKEND_LIFECYCLE_CMD) up

quadlet-down:
	$(BACKEND_LIFECYCLE_CMD) down

quadlet-restart:
	$(BACKEND_LIFECYCLE_CMD) restart

quadlet-status:
	$(BACKEND_LIFECYCLE_CMD) status

quadlet-logs:
	$(BACKEND_LIFECYCLE_CMD) logs

quadlet-test:
	bash tests/deployment/quadlet-lifecycle.sh
