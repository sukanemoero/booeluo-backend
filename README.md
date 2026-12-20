# booeluo

A self-hosted image library with automated processing and AI-assisted discovery.

Keep your illustrations in a private collection, organize them with tags, and explore relationships between images. booeluo combines the familiar image-board experience of [Moebooru](https://github.com/moebooru/moebooru) with a Go processing backend and a React web interface.

> **Status: Alpha (`dev`, beyond the `v0.1.0-alpha.1` release baseline).** Active development preview with the v6 semantic pipeline and AI reliability improvements; full live acceptance remains pending. Not a production-ready release. The standalone frontend is maintained in [booeluo-frontend](https://github.com/sukanemoero/booeluo-frontend/tree/main).

## Features

- **Your own image library.** Store original images in a self-hosted Moebooru instance, with upload security checks, duplicate detection, storage verification and source metadata.
- **Background processing.** Follow durable jobs, step progress, retries and provider capacity waits without keeping the browser open.
- **Image analysis.** Generate structured descriptions, tag candidates, independent content ratings, region observations and multiple embedding representations using configured AI providers.
- **Explore your collection.** Search by image or text, use adaptive multi-space retrieval and optional reranking, compare related illustrations, and explore semantic relationships with recorded evidence.
- **Private by design.** Keep the library on your own server. Provider-backed image analysis requires explicit per-asset transfer approval, even for self-hosted endpoints.
- **Browser interface.** Browse the library, manage uploads, explore analysis results and monitor processing through the separately maintained frontend and authenticated Booru API.

booeluo is under active development. The recommended setup on `dev` enables AI and uses `p2-semantic-v6`, which adds an independent content-rating step to the v5 pipeline. Permanent storage and native Booru browsing also work without AI using `p1-storage-v2`. Configure your own providers, choose models and set a cumulative spending cap. New eligible semantic work inherits [automatic additive tag writeback](docs/writeback.md), with a durable administrator switch and a per-upload opt-out. Actual sending requires verified guard v2. The [AI reliability changes](docs/ai-reliability-patch-series.md) add detail diagnostics, completion bounds and offline efficiency reporting.

## Getting started

On a Linux computer, follow the [installation guide](docs/installation.md) using the `dev` branch (`git clone -b dev https://github.com/sukanemoero/booeluo.git`). Docker is recommended for this alpha; Podman compatibility is still under verification. For a new checkout copy `.env.example` to the repository-root `.env` without overwriting existing settings; for an existing installation copy its previous `deploy/.env` to the root `.env` instead (the old path is ignored, with no fallback) and choose `CONTAINER_ENGINE=docker` or `CONTAINER_ENGINE=podman` (the Makefile defaults to Podman if unset; shell and Make command-line overrides still win). The dev template now enables **`BOOELUO_AI_ENABLED=true`**. For Legacy Mode with the full v6 configuration, prepare the provider configuration and keys and set **`BOOELUO_API_UPLOADS_DEFAULT_PLAN=p2-semantic-v6`** in `.env`. On the Managed feature branch keep `p1-storage-v2` until a release and the desired plan are available; configure the shared destination policy and master key path. Keep AI enabled for subsequent starts and remove conflicting shell overrides.

Configure `deploy/config/providers.yaml` from the [v6 provider example](deploy/config/providers.example.yaml). The registry format remains `version: 2`. The example uses Qwen4 35B A3B via the Venice FP8 route, independent content rating with `detail_contract: v2`, Gemini embeddings (1536 dimensions), all five derived representations and `analysis_preprocessing: conditional-v2`. Review the provider limits, routes, prices, permitted data and cumulative budget before use. Store the API key in the protected AI secrets directory, not in YAML or `.env`. Configure worker deadlines to accommodate the example's 5-minute provider timeout. Existing deployments must merge settings, settle old profile-bound jobs and preserve immutable profile IDs and vector spaces; do not overwrite local files.

For a new standard bundled library, review `make install CHECK=1`, then run `make install INSTALL_CONFIRM=1` using the same topology and settings. Apply includes initialization, startup and verification. If a journaled initial install is interrupted, correct the failure and use `make install RESUME=1 CHECK=1` followed by `make install RESUME=1 INSTALL_CONFIRM=1`. Managed AI automatically selects a first import from a present reviewed v2 YAML on `make install` or `make ai-up`; an existing active release is retained. See [optional arguments](docs/installation.md#optional-arguments) for skipping/requiring import or database-checked first enable. The installer starts storage before AI; see [Managed AI lifecycle](docs/dynamic-ai-provider-management.md#unified-managed-ai-lifecycle-and-legacy-yaml-import) for initial key/import/publication and persistent Registry behavior. The offline `make ai-check` summary currently lists plans only through v5; confirm `enabled: true`, `default_plan: p2-semantic-v6` and v6 availability using authenticated `GET /v1/system/ai`, and check the required workers are ready. Then follow [Getting Started](docs/started.md) to test one approved non-private, non-adult fixture, monitor its v6 job and search your collection. AI enablement is not transfer approval or proof of live provider quality. The browser interface can be added separately using the standalone frontend's Local Live Mode.

Already installed? See [daily operations](docs/operations.md#daily-operations-step-by-step). For a reviewed compatible code update, fetch the desired revision separately (e.g. `git pull --ff-only` on the intended branch), run `make redeploy`, then `make verify`. For a full code and container-image sync, including a cross-version/schema update, use the backup/drain/sync procedure below. Do not repeat initial import on updates. Back up both databases, original images, staging, local configuration, secrets and provider files. Drain old work and stop older Processing roles before migration 0031; verify migrations through 0032 and new JetStream consumers on a disposable copy. Use `make sync CHECK=1` to review the selected image pins, then `make sync SYNC_CONFIRM=1` for a compatible recorded local installation, not the fresh-only installer. Sync explicitly pulls the checked-out ClamAV and selected bundled PostgreSQL/pgvector and NATS image digests before rebuilding and restarting; it does not select unreviewed latest tags or fetch Git. For Legacy provider changes or Managed deployment-policy changes use `make ai-up` (includes preflight). Managed Registry edits use its admin API/UI. See [configuration](docs/configuration.md#where-to-change-settings), [AI services](docs/operations.md#ai-services) and the [AI reference](docs/configuration.md#ai-providers). For intentional storage-only operation, set AI to `false` and the upload default to `p1-storage-v2`.

## Documentation

| Guide | What you will find |
|---|---|
| [Installation](docs/installation.md) | Configure, install and verify the complete AI-enabled v6 stack |
| [Getting Started](docs/started.md) | Upload images, follow processing, view results and search |
| [Web UI](docs/ui-development.md#standalone-frontend) | Standalone browser interface and frontend integration |
| [Configuration](docs/configuration.md) | Customize settings, connections, ports, credentials, provider profiles and budgets |
| [Moebooru](docs/booru.md) | Set up and manage permanent image storage |
| [Operations](docs/operations.md) | Start, stop, maintain, back up and restore your collection |
| [Security](docs/security.md) | Understand exposure, credentials and image privacy |
| [Architecture](docs/architecture.md) | Learn how the system works |
| [API reference](api/openapi.yaml) | Integrate with booeluo using its HTTP API |

## Technology

booeluo uses Go role processes managed by Compose, PostgreSQL with pgvector for durable jobs, analysis evidence and vector search, NATS JetStream for background work, ClamAV and bounded image validation for upload security, and React with TypeScript for its web interface. Moebooru stores original images and native metadata separately. AI providers use immutable profiles and compatible vector spaces.

## Contributing

See [Contributing](CONTRIBUTING.md) for development setup and [Testing](docs/testing.md) for the test suites. Known deployment limitations and recorded verification results are documented in [Acceptance](docs/acceptance.md); the [AI reliability patch series](docs/ai-reliability-patch-series.md) describes the latest regression tests and outstanding live acceptance.

For the upgrade procedure and writeback controls, see [Automatic tag writeback](docs/writeback.md).

## Deployment compatibility

The Makefile separates `CONTAINER_ENGINE` (docker or podman) from `COMPOSE_PROVIDER` (auto, docker-compose or podman-compose). Docker/Docker Compose and Podman/Docker Compose retain the existing path; Podman/podman-compose 1.6.0+ uses the new local-library compatibility adapter (development candidate). All three pairs use the same `make install`, `make up`, `make down`, `make status`, `make verify` and `make sync` interface. See the three-pair CI matrix and actual recorded acceptance before relying on native support for production data. The earlier release-baseline deployment compatibility check passed on Docker but failed rootless Podman bootstrap rerun/container-identity assertions for both database layouts. These historical results do not establish acceptance of the current `dev` head. See [Installation](docs/installation.md), [SELinux and recovery](docs/operations.md#selinux), and [Acceptance](docs/acceptance.md).

## Backend transport

The standard stack keeps the existing HTTP API URL but places it behind an
always-on, official Caddy container. HTTPS and mandatory mTLS are optional root
`.env` settings, applied through the existing guarded `make sync` lifecycle.
`make tls-status` and `make tls-export` inspect the active transport and export
public trust information only. See [Operations](docs/operations.md#backend-http-tls-and-mtls).
Go API admission limits are process-local; this does not add Valkey, a complete
account system, a Caddy plugin or a second workflow engine.

## Branches

- `main`: Reviewed alpha release baseline (`v0.1.0-alpha.1`); use for release-baseline evaluation with its own documentation.
- `dev`: Active development and integration. Use this branch for the latest implementation and AI-enabled v6 installation described above.

## License

booeluo is licensed under the [MIT License](LICENSE).
Third-party components retain their respective licenses. See [third-party notices](THIRD_PARTY_NOTICES.md) for distribution details.
