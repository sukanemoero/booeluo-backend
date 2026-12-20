# Shared helpers of deploy/backup/backup.sh and deploy/backup/restore.sh
# (sourced, not executed). See deploy/backup/README.md.
#
# Everything here works on ONE Compose project, selected by its project label
# (com.docker.compose.project); containers and volumes of other projects are
# never listed, stopped or read.

# shellcheck shell=bash

ENGINE="${CONTAINER_ENGINE:-podman}"

# Services that are infrastructure (kept running during a backup: the
# databases are dumped from them, the broker is not backed up).
BK_INFRA_SERVICES="postgres postgres-booru nats"
# One-shot services (exited; never started or stopped by these tools).
BK_ONESHOT_SERVICES="migrate db-provision moebooru-setup moebooru-provision"
# The Booru server (stopped after the roles, so its image directory and
# database do not change while they are copied).
BK_BOORU_SERVICES="moebooru"
# The only writer of new uploads and of the staging volume (stopped first).
BK_INGRESS_SERVICES="ingress api"
# Volumes that are NOT copied as files: database server data (dumped
# logically instead) and broker state (reconstructed, see README.md).
BK_SKIP_VOLUMES="postgres-data postgres-booru-data nats-data"

log() { printf '%s: %s\n' "${BK_TOOL:-backup}" "$*" >&2; }
die() { printf '%s: error: %s\n' "${BK_TOOL:-backup}" "$*" >&2; exit 1; }
refuse() { printf '%s: refused: %s\n' "${BK_TOOL:-backup}" "$*" >&2; printf '%s: nothing was changed\n' "${BK_TOOL:-backup}" >&2; exit 3; }

in_list() { # in_list word "list of words"
	local w
	for w in $2; do [ "$w" = "$1" ] && return 0; done
	return 1
}

require_tools() {
	local t
	for t in "$@"; do command -v "$t" >/dev/null 2>&1 || die "required tool '$t' not found"; done
}

# Project names follow the Compose rules; the default project of the real
# installation is only accepted where a caller explicitly allows it.
valid_project_name() { [[ "$1" =~ ^[a-z0-9][a-z0-9_-]{0,62}$ ]]; }

# project_containers PROJECT -> lines "id<TAB>service<TAB>status<TAB>image-id<TAB>image-ref"
project_containers() {
	local ids
	ids="$("$ENGINE" ps -a -q --filter "label=com.docker.compose.project=$1")" || return 1
	[ -n "$ids" ] || return 0
	# shellcheck disable=SC2086
	"$ENGINE" inspect --format '{{.Id}}	{{index .Config.Labels "com.docker.compose.service"}}	{{.State.Status}}	{{.Image}}	{{.Config.Image}}' $ids
}

# project_volumes PROJECT -> lines "volume-name<TAB>compose-volume-key"
project_volumes() {
	local names n key native
	names="$("$ENGINE" volume ls -q --filter "label=com.docker.compose.project=$1")" || return 1
	for n in $names; do
		key="$("$ENGINE" volume inspect --format '{{index .Labels "com.docker.compose.volume"}}' "$n")" || return 1
		if [[ -z $key || $key == '<no value>' ]]; then
			# Native podman-compose labels project ownership but omits the
			# Compose volume key. Accept only project-owned standard names.
			native="$("$ENGINE" volume inspect --format '{{index .Labels "io.podman.compose.project"}}' "$n")" || return 1
			[[ $native == "$1" && $n == "$1"_* ]] || die "volume $n has no verified Compose volume key"
			key=${n#"$1"_}
			in_list "$key" "postgres-data postgres-booru-data nats-data staging artifacts clamav-db moebooru-data caddy-data caddy-config" ||
				die "unrecognized native volume $n; review backup topology"
		fi
		printf '%s\t%s\n' "$n" "$key"
	done
}

# container_of PROJECT SERVICE [status] -> first container id of that service
container_of() {
	# No early exit in awk: it would end the pipe with SIGPIPE under pipefail.
	project_containers "$1" | awk -F'\t' -v s="$2" -v st="${3:-}" '!f && $2 == s && (st == "" || $3 == st) { print $1; f = 1 }'
}

# Superuser of a bundled PostgreSQL server container (the image's POSTGRES_USER).
pg_admin_of() {
	"$ENGINE" inspect --format '{{range .Config.Env}}{{println .}}{{end}}' "$1" | sed -n 's/^POSTGRES_USER=//p' | sed -n 1p
}

# psql inside a bundled server container over the local socket (the image
# trusts local connections, so no password is read or passed).
#   pg_query CONTAINER DB SQL  -> unaligned, tab-separated, tuples only
pg_query() {
	local c="$1" db="$2" sql="$3" admin
	admin="$(pg_admin_of "$c")"
	[ -n "$admin" ] || die "cannot determine the administrator of PostgreSQL container ${c:0:12}"
	"$ENGINE" exec -u postgres "$c" psql -X -w -v ON_ERROR_STOP=1 -U "$admin" -d "$db" -At -F $'\t' -c "$sql"
}

# Exact row count of every table (all user schemas) of a database:
# lines "schema.table<TAB>count". Generic: covers tables added by later
# migrations without a change here.
SQL_TABLE_COUNTS="SELECT n.nspname || '.' || c.relname,
  (xpath('/row/c/text()', query_to_xml(format('SELECT count(*) AS c FROM %I.%I', n.nspname, c.relname), false, true, '')))[1]::text
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p') AND n.nspname NOT IN ('pg_catalog', 'information_schema') AND n.nspname NOT LIKE 'pg\_toast%'
  AND NOT c.relispartition
ORDER BY 1"

# Content fingerprint of every table (all user schemas) of a database:
# lines "schema.table<TAB>sha256", where the hash covers the text form of
# every row, sorted, under fixed output settings (UTC, ISO dates, hex bytea,
# shortest exact floats), so the same rows give the same hash on any server
# of the same major version. Streams through COPY (no table is held in
# memory). Generic like SQL_TABLE_COUNTS: tables of later migrations (e.g.
# B4's booru_post_metadata / asset_metadata) are covered without a change.
#   pg_table_hashes CONTAINER DB
PG_HASH_SETTINGS="SET TimeZone = 'UTC'; SET DateStyle = 'ISO, YMD'; SET IntervalStyle = 'postgres'; SET bytea_output = 'hex'; SET extra_float_digits = 1"
pg_table_hashes() {
	local c="$1" db="$2" admin tbl h
	admin="$(pg_admin_of "$c")"
	[ -n "$admin" ] || die "cannot determine the administrator of PostgreSQL container ${c:0:12}"
	while IFS= read -r tbl; do
		[ -n "$tbl" ] || continue
		h="$("$ENGINE" exec -u postgres "$c" psql -X -w -q -v ON_ERROR_STOP=1 -U "$admin" -d "$db" \
			-c "$PG_HASH_SETTINGS" -c "COPY (SELECT t::text FROM $tbl t ORDER BY 1) TO STDOUT" | sha256sum | awk '{print $1}')" ||
			die "cannot read table $tbl of database $db"
		printf '%s\t%s\n' "$tbl" "$h"
	done < <(pg_query "$c" "$db" "SELECT format('%I.%I', n.nspname, c.relname) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
	  WHERE c.relkind IN ('r', 'p') AND n.nspname NOT IN ('pg_catalog', 'information_schema') AND n.nspname NOT LIKE 'pg\_toast%' AND NOT c.relispartition ORDER BY 1")
}

# Non-template databases of a server except the maintenance database "postgres".
SQL_DATABASES="SELECT datname, pg_get_userbyid(datdba) FROM pg_database WHERE NOT datistemplate AND datname <> 'postgres' ORDER BY 1"

# schema_migrations of every schema that has one (Processing: version/name/
# checksum; Moebooru/Rails: version) -> JSON object {schema: [rows...]}.
pg_migrations_json() { # CONTAINER DB
	local c="$1" db="$2" schemas s out="{}" rows
	schemas="$(pg_query "$c" "$db" "SELECT n.nspname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relname = 'schema_migrations' AND c.relkind = 'r' ORDER BY 1")"
	for s in $schemas; do
		# The name is interpolated into SQL below: only plain identifiers.
		[[ "$s" =~ ^[a-z_][a-z0-9_]{0,62}$ ]] || die "unsupported schema name '$s' in database $db"
		rows="$(pg_query "$c" "$db" "SELECT coalesce(json_agg(to_jsonb(t) ORDER BY t.version), '[]'::json) FROM \"$s\".schema_migrations t")"
		# Processing stores the checksum as bytea: render it as hex.
		out="$(jq -c --arg s "$s" --argjson r "$rows" '. + {($s): ($r | map(if has("checksum") then .checksum |= ltrimstr("\\x") else . end))}' <<<"$out")"
	done
	printf '%s\n' "$out"
}

# Runs a short-lived helper container from a LOCAL image (no pull, no
# network) with one volume mounted. Used to read/write volume contents
# without starting any service of the project.
#   helper_run IMAGE VOLUME MOUNT_MODE(ro|rw) cmd...      (stdin not attached)
#   helper_run_in IMAGE VOLUME MOUNT_MODE cmd...          (stdin attached, e.g. a tar stream)
helper_run() { _helper "" "$@" </dev/null; }
helper_run_in() { _helper -i "$@"; }
_helper() {
	local interactive="$1" image="$2" vol="$3" mode="$4"
	shift 4
	"$ENGINE" run --rm $interactive --pull=never --network none --security-opt no-new-privileges:true \
		--user 0:0 --entrypoint /bin/sh -v "$vol:/vol:$mode" "$image" -ec "$*"
}

# File listing of a volume: "sha256  ./path" lines, sorted (regular files);
# symbolic links and other entries are listed separately so nothing is
# silently skipped.
VOLUME_LIST_CMD='cd /vol && find . -type f -print0 | LC_ALL=C sort -z | xargs -0r sha256sum'
VOLUME_OTHER_CMD='cd /vol && find . ! -type f ! -type d -printf "%y %p\n" | LC_ALL=C sort'

sha256_file() { sha256sum "$1" | awk '{print $1}'; }

# Repository root (git metadata is read-only).
repo_root() { cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd; }

# Refuse a target path inside the repository working tree (dumps and
# secrets must never become committable files).
refuse_inside_repo() {
	local p root
	root="$(repo_root)"
	p="$(realpath -m -- "$1")"
	case "$p/" in "$root"/*) refuse "$2 ($p) is inside the repository $root; choose a directory outside it" ;; esac
}
