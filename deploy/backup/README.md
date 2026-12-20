# Backup and restore: reference

Operator procedure (commands, refusals, digest, restore into a new project,
upgrade and rollback): [docs/operations.md, *Backup and restore*](../../docs/operations.md#backup-and-restore)
and [*Upgrading from P0*](../../docs/operations.md#upgrading-from-p0). This
file is the detailed reference behind it: what exactly is backed up and why,
the quiesce internals, the directory and manifest format, the restore steps
and their checks, the trust model, and the drill.

Tooling: [backup.sh](backup.sh), [restore.sh](restore.sh), [lib.sh](lib.sh),
Make fragment [backup.mk](backup.mk) (included by the top-level Makefile),
drill [tests/backup/drill.sh](../../tests/backup/drill.sh).

- [What a complete backup is](#what-a-complete-backup-is)
- [Consistency boundary (quiesce)](#consistency-boundary-quiesce)
- [Commands and protection](#commands-and-protection)
- [Restore (into a new project only)](#restore-into-a-new-project-only)
- [Drill](#drill)
- [Limitations](#limitations)

## What a complete backup is

**AI configuration:** the current backup format includes the PostgreSQL budget history but does not bundle `deploy/config/providers.yaml` or the provider key directory (`deploy/secrets/ai/` by default). Keep a separate protected backup of the actual provider file and credential directory when AI is enabled. Restore them deliberately with matching profile IDs and budget-account identities; do not create fresh accounts to discard historical usage. See [AI services](../../docs/operations.md#ai-services).

A database dump alone is not an image collection backup. The consistency
unit is the whole installation at one quiesced point:

| Part | Where | How it is backed up |
|---|---|---|
| Processing database (`booeluo_processing`: jobs, steps, events, outbox, assets, revisions, embeddings, storage records, Booru bindings, source metadata snapshots `booru_post_metadata`, `asset_metadata`, `booru_posts.current_metadata_version`) | `postgres` server | `pg_dump -Fc` of the **whole database** (every schema and table; tables added by later migrations are included without a change) |
| Moebooru database (`moebooru`: posts, md5 index, users incl. the service account and its API key) | `postgres-booru` (`POSTGRES_INSTANCES=2`) or the shared `postgres` | `pg_dump -Fc` of the whole database; the server is found per project (`postgres-booru` when that service exists) |
| Other non-template databases on those servers (e.g. the empty maintenance database `booru_admin`) | same | dumped too (generic), so nothing on a bundled server is silently skipped; only `postgres` is excluded |
| Moebooru originals (`data/image/…`, previews, `work/`) | volume `moebooru-data` | tar of the volume (numeric owners, permissions, ACLs, xattrs) + sorted sha256 list of every file |
| Retained staging files (unstored, pending, uncertain, unresolved, transformed originals) | volume `staging` | the same; the only copy of an upload until Moebooru holds a verified one |
| Caddy PKI and state (`caddy-data`, `caddy-config`) | project volumes | tar after stopping ingress; includes private CA/server keys: encrypt and restrict the backup, restore the original authority, and verify its public fingerprint |
| Any other named volume of the project (added later) | — | the same (every project volume except the three below) |
| JetStream (`nats-data`) | volume `nats-data` | **not backed up** (below) |
| PostgreSQL server data directories (`postgres-data`, `postgres-booru-data`) | volumes | not copied as files: the logical dumps replace them |
| Secret files, bootstrap state, local configuration | `BOOELUO_SECRETS_DIR`, `deploy/.bootstrap-state`, `.env`, `deploy/compose.override.yaml`, `deploy/config/booeluo.local.yaml`, `BOOELUO_CONFIG_FILE`, `BOOELUO_BOORU_CONFIG_FILE` | **separate** bundle (`make backup-secrets`), never in the data backup |

### Roles and grants

Role definitions (with password hashes) are cluster-wide and are **not** in
`pg_dump`; they are not dumped with `pg_dumpall --globals-only` either, so
no password hash ever lands in the data backup. Instead the restore
re-creates every role with the existing, explicit provisioning
(`make bootstrap` provisions `booeluo_migrator`/`booeluo_app` on the new
`postgres` volume, `make booru-provision` creates the Moebooru owner and
runtime roles and the `moebooru` database) from the restored secret files,
and `pg_restore` then restores object ownership, every `GRANT` and the
`ALTER DEFAULT PRIVILEGES` of the dump. The manifest records the object
owners and extensions of every database; `make processing-db-check` and
`make booru-check` verify the result (`restore-verify` runs both).

### JetStream is reconstructed, not restored

This follows from the delivery design ([architecture.md, *Delivery and
recovery*](../../docs/architecture.md#delivery-and-recovery)) and is exercised
in the drill:

- PostgreSQL is the source of truth. The broker holds only dispatch
  messages (identities, no data) and notifications; SSE replay reads
  PostgreSQL.
- Streams and consumers are created by `migrate -provision-nats`, which the
  restored stack's `migrate` runs on its new, empty broker volume.
- Outbox rows still `pending` at the backup point are published to the new
  broker by the outbox role.
- A step that was `queued` with its dispatch already `published` to the old
  broker is recovered by the coordinator's lost-dispatch rule: it is
  redispatched after `coordinator.stale_dispatch_after` (default **15m**,
  doubled per earlier redispatch) as a new dispatch generation. This uses
  one of `coordinator.max_redispatches` (default 3); a step whose budget is
  exhausted ends `redispatch_exhausted` and can be retried with
  `POST /v1/jobs/<id>/retry`. Set `BOOELUO_COORDINATOR_STALE_DISPATCH_AFTER`
  (minimum 30s) on the restored stack to recover sooner.
- A step still `running` (only when the drain timed out) has a lease in the
  dump; after the restore the lease is expired and the coordinator reclaims
  and retries it (one attempt is counted).
- Restoring an old broker volume would instead bring back stale messages
  next to a new consumer state; they would be fenced, but nothing would be
  gained. Copying it is therefore deliberately not done.

## Consistency boundary (quiesce)

`make backup` establishes one backup point for all parts:

1. **Stop `api`.** No new upload is accepted and nothing writes the staging
   volume (the api is its only writer and owns the cleanup loop). Clients
   get connection errors meanwhile; accepted uploads (202) are durable.
2. **Drain** (`BACKUP_DRAIN_TIMEOUT`, default 120s): the coordinator,
   outbox and workers keep running until no step is `running` and no outbox
   row is `pending` (two consecutive polls). Queued steps whose worker is
   not running stay queued (and are recovered as above). A timeout is
   recorded in the manifest (`quiesce.drained: false`) and the backup
   continues; `BACKUP_REQUIRE_DRAINED=1` aborts instead (and restarts
   everything).
3. **Stop every other long-running booeluo role** (coordinator, outbox,
   worker-embedding and the opt-in worker-ingestion and worker-metadata:
   every service that is not infrastructure, Moebooru or a one-shot and is
   `running` or `restarting`; roles in any other state are recorded in
   `quiesce.not_running` and left alone). A worker stops fetching and finishes or hands back its attempt
   within `drain_deadline`. An upload whose outcome is unknown stays
   `uncertain` in the database and is reconciled by md5 later: Moebooru is
   stopped only **after** the worker, so the Moebooru database and the
   Processing database describe the same set of sends.
4. **Stop `moebooru`.** Its database and image directory no longer change.
5. Dump the databases (PostgreSQL keeps running) and copy the volumes.
6. **Start exactly the containers that were stopped** (Moebooru, roles,
   api last; `docker/podman start`, no recreation or build;
   `BACKUP_RESTART=0` leaves them stopped). The restart also runs when the
   backup fails; a failed backup directory is renamed `<id>.incomplete`.

Unresolved ingestion evidence (`booru_upload_operations`, `asset_storage`
with its reason) and pending accepted images (staged file + job) are part of
the Processing dump and the staging volume of the same point.

The downtime is the drain plus the copy time; uploads are refused for the
whole window. A live, non-quiesced backup is not supported in P1.

## Commands and protection

The commands are in [docs/operations.md](../../docs/operations.md#taking-a-backup).
Implementation notes:

- Both tools refuse output directories inside the repository (dumps and
  secrets can never become committable files) and a secrets directory inside
  the data directory. A directory they create is made under umask 077; an
  existing parent (e.g. `$HOME`) is never chmod-ed. Each backup is a new
  subdirectory (0700), every file 0600; the temporary dump inside the
  PostgreSQL container is written under umask 077 and removed even when the
  copy fails.
- Values from the catalog that reach SQL (schema and database names) are
  checked against `^[a-z_][a-z0-9_]*$` first; a database with another name is
  not backed up by this tool (error).
- `make backup` prints the **backup digest**: the sha256 of `SHA256SUMS`,
  which lists `manifest.json` and every other file. Recorded out of band, it
  turns the directory's self-consistency check into an integrity check
  (`BACKUP_EXPECT_SHA256` for `backup-verify`, `restore-plan`, `restore`).

### Directory layout

The backup directory:

```text
bk-<id>/
  manifest.json            identity, versions, images, migrations, counts, summaries, files
  SHA256SUMS               every file of the directory
  db/<server>/<database>.pgdump      pg_dump custom format
  volumes/<volume>.tar               file copy of the volume
  volumes/<volume>.sha256            sorted "sha256  ./path" of every regular file
  volumes/<volume>.other             non-regular entries (symlinks, …), normally empty
```

### Manifest (`manifest_version: 1`; fields added later are optional for readers)

| Key | Content |
|---|---|
| `backup_id`, `project`, `complete` | identity; `complete` is written last |
| `timestamps` | `started`, `quiesced` (the backup point), `copied`, `finished` (UTC) |
| `source` | `git_sha` and `git_dirty` of the checkout running the tool, engine, kernel |
| `topology` | PostgreSQL servers present; Processing database and schema |
| `quiesce` | `drained`, the services stopped per group (`stopped.ingress/roles/booru`), roles that were not running (`not_running`, with their state) |
| `images[]` | per container: service, state at backup, image reference, image id, repo digests |
| `moebooru.pins` | from the image: Moebooru commit, Debian snapshot, base images |
| `databases[]` | server, database, owner, administrator, server and pg_dump versions, dump file, **row count of every table**, **content fingerprint of every table** (`table_sha256`: sha256 of the sorted text form of all rows under fixed output settings — UTC, ISO dates, hex bytea, exact floats; streamed through `COPY`), `schema_migrations` rows (Processing: version, name, checksum; Moebooru: versions), **state summaries** (group counts of every `state`/`status` column: jobs, job_steps, outbox, asset_storage, booru_upload_operations, …), extensions, object owners |
| `source_metadata` | source metadata summary (or `null` before migration 0008): posts with metadata, snapshot versions, current versions histogram, `asset_metadata` states |
| `volumes[]` | volume key, archive, file list and its sha256, regular file count, other entries, total bytes |
| `not_backed_up` | the skipped volumes with the reason; secrets/config pointer |
| `files[]` | path, sha256 and size of every dump and archive |

## Restore (into a new project only)

Commands, refusals and port advice: [docs/operations.md](../../docs/operations.md#restoring-into-a-new-project-only).

### Trust model

The backup directory and the secrets bundle are **input**, not code:

- Every manifest value that reaches SQL, a path or a shell string is
  validated before use: database and owner names and the Processing
  database/schema `^[a-z_][a-z0-9_]{0,62}$`, servers `postgres` or
  `postgres-booru`, dump paths exactly `db/<server>/<database>.pgdump`,
  volume keys and archive paths `volumes/<volume>.tar`, image references and
  service names; the backup directory must contain only regular files and
  directories. Catalog values read back from the restored databases and used
  in helper-container commands (Moebooru md5 and file extension, staging
  references) are validated the same way in `restore-verify`.
- The secrets bundle is listed before extraction: only regular files and
  directories, only `./SHA256SUMS`, `./secrets/<file>` and `./config/<file>`,
  no absolute or `..` paths, no links or devices. It is extracted with
  `--no-same-owner`, checked again for non-regular entries and against its
  own `SHA256SUMS`, and copied with `cp -P`.
- The checksums inside the directory detect accidental damage only. Against
  a deliberate rewrite, pass the digest recorded at backup time
  (`BACKUP_EXPECT_SHA256`); without it the tool logs that it trusts the
  directory as it is.
- `pg_restore` runs as the superuser of the **new** project's own server,
  never against the source or any other project.
- The restore does not inherit the checkout's local Compose context:
  `deploy/compose.override.yaml` and `.env` are ignored (Compose runs
  with an explicit, empty `--env-file`; Make runs with `COMPOSE_OVERRIDE=`).

`restore` then:

1. verifies the secrets bundle and copies its secret files into the new
   secrets directory (0700; values never printed);
2. `make bootstrap` with the backup's topology (`POSTGRES_INSTANCES` 1 or 2,
   one local NATS) on new volumes: provisions the Processing roles;
3. `make booru-provision`: Moebooru roles and the empty `moebooru` database
   (only when the backup has the Booru; a backup of a P0 installation has
   neither the Moebooru database nor its image);
4. `pg_restore --single-transaction --exit-on-error` of every dumped
   database as the server administrator (a database that does not exist
   yet is created with its recorded owner);
5. creates every backed-up volume as `<project>_<volume>` (with the Compose
   project labels) and extracts the archive;
6. **data verification before anything writes:** the row count **and the
   content fingerprint** of every table of every database (so metadata
   versions and digests, `asset_metadata`, `current_metadata_version`,
   storage, job, step and event rows are byte-identical), all
   `schema_migrations` rows and the sha256 list of every volume must equal
   the manifest, otherwise it stops (a manifest without fingerprints, from
   an older tool, is checked by row counts only);
7. starts the services that were running at the backup point (with their
   Compose profiles, `--no-build --wait`): `migrate` (migrations verified,
   JetStream provisioned fresh), Moebooru setup (migrations, accounts
   checked against the restored secrets), the roles and Moebooru.

`restore-verify` (read-only, re-runnable) checks on the running project:
migrations of every database; for every `stored` asset revision its bound
post exists in Moebooru with the recorded md5 and its original file in
`moebooru-data` has the recorded `stored_sha256` and md5; every
`booru_posts` row has its post; every unreleased staged input (pending,
uncertain, unresolved, failed, transformed) is present with its revision
sha256; backup-point vs current state summaries and every non-stored storage
record (pending/unresolved, with reason); source metadata when present
(`current_metadata_version` is each post's newest snapshot, every available
`asset_metadata` row has its snapshot, summary and table fingerprints vs the
backup point; a later refresh is reported, not failed); parts that do not
exist in the backup (Booru, storage tables) are skipped;
`make processing-db-check` and `make booru-check` (roles, grants, logins);
JetStream streams and consumers; every long-running service healthy.

After a restore, services that were stopped at the backup point (e.g. a
worker an operator had stopped) are not started; start them explicitly.
Old instances appear as stale in `GET /v1/system/health` until the
heartbeat retention removes them.

## Drill

`tests/backup/drill.sh` runs the whole procedure against two disposable
projects (`<prefix>` and `<prefix>r`) on loopback ports it is given, with
secrets, state and backups in a scratch directory outside the repository:

```bash
make booru-image BOOELUO_MOEBOORU_IMAGE_TAG=<tag>
export DRILL_PREFIX=booeluo-drill DRILL_DIR=/tmp/booeluo-drill DRILL_PORT_BASE=59000 DRILL_IMAGE_TAG=<tag>
tests/backup/drill.sh all     # up, content, backup, restore, verify, post
# DRILL_POSTGRES_INSTANCES=1: Moebooru on the shared postgres server (default 2: postgres-booru)
# DRILL_POISON_LOCAL_CONFIG=1: prove the restore ignores .env and deploy/compose.override.yaml
tests/backup/drill.sh down    # remove both projects with their volumes, and the scratch files
```

Source content: two PNGs (stored, staging released by a 1-minute
retention), a JPEG with a comment segment (stored **transformed**, staging
retained), a `p1-storage-v2` PNG whose metadata is acquired (version 1),
then its post is re-tagged through the Moebooru API and an explicit refresh
records version 2, an unresolved upload (`booru_post_deleted`), and a
pending accepted image (worker-ingestion stopped, so its dispatch exists
only in the source broker). worker-ingestion and worker-metadata run in the
source.

Checks: the backup stops worker-metadata, lists it in the manifest and
fingerprints the metadata tables; the source state is unchanged across the
backup window; the digest is recorded apart. Refused, with nothing created:
source and default project, busy and default port, existing secrets
directory, tampered checksums, a manifest with an injected database name
(checksums regenerated), a digest mismatch (`backup-verify` and
`restore-plan`), secrets bundles with a symbolic-link, hard-link or `..`
member, and a second restore into the restored project. The restore itself
runs with the recorded digest; with `DRILL_POISON_LOCAL_CONFIG=1` it proves
that the local `.env` and `compose.override.yaml` were not applied.
Then `restore-verify`. The API facts of every job (storage and metadata:
version, digest, tags, timestamps) and a row-level listing (posts with every
metadata version and digest, `asset_metadata`, storage, jobs with steps and
events) are compared with the source at the backup point; the only expected
difference is a `step.redispatched` event of the pending image on the new
broker. Finally: worker-ingestion on the restored stack stores the pending
image; a new image and a duplicate of a restored post are stored; another
tag edit and refresh produce metadata version 3 on the restored stack; a
new `p1-storage-v2` upload gets metadata version 1; the source stack still
stores images.

## Limitations

- No point-in-time recovery, no WAL archiving, no incremental backups; data
  accepted after the backup point is lost on restore. No zero-loss claim.
- Requires downtime for uploads (and processing) during the drain and copy.
- Bundled servers only: an external PostgreSQL server, an external broker
  or an external Moebooru are not handled (use the provider's own backup
  for those, with the same quiesce order).
- Restore needs the original secrets bundle: Moebooru's password salt and
  the service account's API key are checked against the restored database.
- A non-`public` Processing schema (`BOOELUO_POSTGRES_SCHEMA`) is not
  exercised: provisioning creates that schema before `pg_restore`, which
  then fails on `CREATE SCHEMA`; restore such a database manually.
- Verified topologies: `POSTGRES_INSTANCES=2` and `=1` with one bundled
  NATS, public Processing schema, committed configuration files; and a P0
  installation without the Booru (restored for a rollback, then started
  from the P0 checkout; [operations.md, *Rollback*](../../docs/operations.md#rollback)).
- The restore is verified into a new project on the same host and engine
  (rootless Podman); a different host, engine or PostgreSQL major version is
  not verified.
- The secrets bundle and the data backup are not encrypted by the tools.
- Table fingerprints assume the same PostgreSQL major version and collation
  on both sides (the bundled image); a restore elsewhere would fail the
  check even with identical rows.
- Backups are full copies; their size grows with the image collection;
  there is no retention or rotation of backups.
- Volumes are copied with a helper container from the local PostgreSQL
  image (`--network none`); files are read as container root, so the copy
  includes files of every owner in those volumes.
