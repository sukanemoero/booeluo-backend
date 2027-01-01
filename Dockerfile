# Shared multi-stage build for booeluo processing role images.
#
#   podman build --build-arg SERVICE=<role> -t processing-<role> .
#   (or: docker build ...; base images are fully qualified for both engines)
#
# SERVICE must be one of the known roles and ./cmd/<role> must exist: `api`,
# `migrate`, `coordinator`, `outbox`, `worker-embedding`, `worker-ingestion`,
# `worker-metadata`, `worker-attributes` and `worker-vision`.
# deploy/compose.yaml tags each image explicitly (localhost/booeluo/processing-<role>:<version>).
#
# The runtime image is `scratch`: a static binary, notices, CA certificates, no
# shell, non-root user, exec-form entrypoint (receives SIGTERM directly).
# No credentials are baked in; they are mounted at runtime as secret files.

# Go 1.27.4 on Debian trixie, pinned by digest.
ARG GO_IMAGE=docker.io/library/golang:1.27.4-trixie@sha256:0265811751813d84b20ece57dc7af6c2f9832595c5e8dc3d138f05aca9f9bf28

FROM ${GO_IMAGE} AS build
ARG SERVICE
RUN case "${SERVICE}" in \
      api|coordinator|outbox|worker-embedding|worker-ingestion|worker-metadata|worker-attributes|worker-vision|migrate) ;; \
      *) echo "invalid SERVICE '${SERVICE}': expected api|coordinator|outbox|worker-embedding|worker-ingestion|worker-metadata|worker-attributes|worker-vision|migrate" >&2; exit 1 ;; \
    esac
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download && go mod verify
COPY . .
RUN test -f "cmd/${SERVICE}/main.go" || { echo "cmd/${SERVICE} is not implemented yet" >&2; exit 1; }
ARG BOOELUO_BUILD_COMMIT=""
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    export CGO_ENABLED=0 GOOS=linux && \
    case "$BOOELUO_BUILD_COMMIT" in *[!0-9a-f]*) exit 1 ;; esac && \
    go build -trimpath -buildvcs=false -ldflags="-s -w -X github.com/sukanemoero/booeluo-backend/internal/modules/api.buildCommit=$BOOELUO_BUILD_COMMIT" \
      -o /out/app "./cmd/${SERVICE}" && \
    sh scripts/collect-licenses.sh "./cmd/${SERVICE}" /out/licenses
# Mount point of the staging volume, owned by the runtime user: a new named
# volume is initialized from it (copy-up), so the read-only root keeps one
# writable directory for the api role. worker-embedding and worker-ingestion
# mount it read-only; unused by the other roles (worker-metadata never reads
# image inputs).
RUN install -d /out/staging /out/artifacts

FROM scratch AS runtime
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/app /app
COPY --from=build /out/licenses/ /usr/share/licenses/booeluo/
COPY --from=build --chown=65532:65532 /out/staging /var/lib/booeluo/staging
COPY --from=build --chown=65532:65532 /out/artifacts /var/lib/booeluo/artifacts
USER 65532:65532
ENTRYPOINT ["/app"]
