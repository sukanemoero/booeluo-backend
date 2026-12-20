#!/usr/bin/env bash
# Local infrastructure bootstrap for deploy/compose.yaml (docs/operations.md#bootstrap).
#
#   deploy/bootstrap.sh plan     print the redacted proposed topology; changes nothing
#   deploy/bootstrap.sh validate run the apply preflight with the resolved topology;
#                                print the plan and exit without applying (CHECK=1)
#   deploy/bootstrap.sh apply    validate, create missing secrets (add-only), start the
#                                selected local servers, wait until healthy, provision the
#                                Processing database roles on a NEW postgres volume only
#                                (an existing one needs the explicit `make
#                                processing-db-provision`), record state
#   deploy/bootstrap.sh check    validate the recorded topology against the current
#                                environment (used by `make compose-up`); changes nothing
#   deploy/bootstrap.sh render   validate a topology and render it with `compose config`
#                                only (no state, volume or secret access; `make compose-config`)
#
# Normally run through `make bootstrap` / `make bootstrap-plan`.
#
# Counts (local servers, not databases, schemas or replicas):
#   POSTGRES_INSTANCES  0 | 1 | 2   0: external PostgreSQL only; 1: one local server
#                                   (`postgres`, profile bundled-postgres) for Processing;
#                                   2: additionally `postgres-booru` (profile
#                                   bundled-postgres-booru), an independent server
#                                   reserved for Booru's native database
#   NATS_INSTANCES      0 | 1       0: external NATS only; 1: local `nats` (bundled-nats)
# Precedence: make command line > process environment > recorded state > default (1/1).
# The root .env is never read for counts (it is Compose's interpolation file).
#
# Other inputs (environment):
#   COMPOSE                     compose command incl. -f files (default: isolated Compose with --env-file /dev/null)
#   CONTAINER_ENGINE            engine CLI used for volume checks (default podman)
#   BOOELUO_BOOTSTRAP_STATE     state file (default deploy/.bootstrap-state; relative to the repo root)
#   BOOELUO_SECRETS_DIR         secret directory, absolute (default <repo>/deploy/secrets)
#   COMPOSE_PROJECT_NAME        Compose project (default from compose.yaml: booeluo)
#   BOOTSTRAP_TRANSITION=1      accept a count change against the recorded state or the
#                               existing volumes (no data is migrated, moved or deleted)
#   BOOTSTRAP_RECOVER=1         explicit interrupted-first-bootstrap recovery;
#                               no recorded state, same topology, local servers only
#   BOOTSTRAP_FRESH_ONLY=1      installer guard: apply only, local topology,
#                               refuse any recorded state or existing infrastructure volume
#   BOOTSTRAP_WAIT_TIMEOUT      seconds for `up --wait` (default 180)
#   BOOELUO_POSTGRES_ADMIN_USER administrator of the Processing server (default
#                               booeluo_processing); a role using it is reported as
#                               legacy superuser mode
#   POSTGRES_INSTANCES_ORIGIN / NATS_INSTANCES_ORIGIN
#                               set by the Makefile ($(origin ...)) for the plan output
#
# Exit status: 0 ok, 2 invalid input (nothing touched), 3 refused (nothing touched),
# 1 other failure.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

ACTION="${1:-${BOOTSTRAP_ACTION:-plan}}"
case "$ACTION" in plan | validate | apply | check | render) ;; *)
	echo "bootstrap: unknown action '$ACTION' (plan|validate|apply|check|render)" >&2
	exit 2
	;;
esac

die() { echo "bootstrap: $*" >&2; exit 1; }
usage_error() { echo "bootstrap: $*" >&2; echo "bootstrap: nothing was changed" >&2; exit 2; }

TMP="$(mktemp -d "${TMPDIR:-/tmp}/booeluo-bootstrap.XXXXXX")"
trap 'rm -rf -- "$TMP"' EXIT

# ---------------------------------------------------------------- state file
STATE="${BOOELUO_BOOTSTRAP_STATE:-deploy/.bootstrap-state}"
[ -n "$STATE" ] || usage_error "BOOELUO_BOOTSTRAP_STATE is set but empty"
case "$STATE" in /*) ;; *) STATE="$ROOT/$STATE" ;; esac

state_get() { sed -n "/^$1=/{s/^$1=//;p;q;}" "$STATE"; }
HAVE_STATE=0
if [ "$ACTION" != render ] && [ -e "$STATE" ]; then
	[ -f "$STATE" ] && [ -r "$STATE" ] || usage_error "state file $STATE is not a readable file"
	[ "$(state_get version)" = 1 ] || usage_error "state file $STATE has an unknown format (expected version=1); inspect it, nothing was changed"
	HAVE_STATE=1
	S_PROJECT="$(state_get project)"
	S_PG="$(state_get postgres_instances)"
	S_NATS="$(state_get nats_instances)"
	S_PROFILES="$(state_get profiles)"
	S_SECRETS="$(state_get secrets_dir)"
	S_CREATED="$(state_get created_at)"
	case "$S_PG$S_NATS" in 00 | 01 | 10 | 11 | 20 | 21) ;; *) usage_error "state file $STATE records invalid counts" ;; esac
fi

# -------------------------------------------------------- counts, validated first
resolve_count() { # name allowed... -> sets VALUE and SOURCE
	local name="$1" origin_var="${1}_ORIGIN" recorded="$2" v src
	if [ "${!name+x}" = x ]; then
		v="${!name}"
		case "${!origin_var:-environment}" in "command line") src="make command line" ;; *) src="environment" ;; esac
	elif [ -n "$recorded" ]; then
		v="$recorded"; src="recorded state"
	else
		v=1; src="default"
	fi
	VALUE="$v"; SOURCE="$src"
}
resolve_count POSTGRES_INSTANCES "${S_PG:-}"; PG="$VALUE"; PG_SRC="$SOURCE"
resolve_count NATS_INSTANCES "${S_NATS:-}"; NATS="$VALUE"; NATS_SRC="$SOURCE"
case "$PG" in 0 | 1 | 2) ;; *) usage_error "POSTGRES_INSTANCES='$PG' is not supported: use 0 (external), 1 (one local server) or 2 (local Processing and Booru servers)" ;; esac
case "$NATS" in 0 | 1) ;; *) usage_error "NATS_INSTANCES='$NATS' is not supported: use 0 (external) or 1 (one local server)" ;; esac

PROFILES=""
SERVICES=()
add_profile() { PROFILES="${PROFILES:+$PROFILES,}$1"; }
[ "$PG" -ge 1 ] && { add_profile bundled-postgres; SERVICES+=(postgres); }
[ "$PG" -eq 2 ] && { add_profile bundled-postgres-booru; SERVICES+=(postgres-booru); }
[ "$NATS" -eq 1 ] && { add_profile bundled-nats; SERVICES+=(nats); }

# ----------------------------------------------------------------- secrets dir
if [ "${BOOELUO_SECRETS_DIR+x}" = x ]; then
	case "$BOOELUO_SECRETS_DIR" in /*) ;; *) usage_error "BOOELUO_SECRETS_DIR must be an absolute path (got '$BOOELUO_SECRETS_DIR')" ;; esac
	SECRETS_DIR="${BOOELUO_SECRETS_DIR%/}"
else
	SECRETS_DIR="$ROOT/deploy/secrets"
fi
export BOOELUO_SECRETS_DIR="$SECRETS_DIR"

# ------------------------------------------------------- effective configuration
read -r -a COMPOSE_CMD <<<"${COMPOSE:-bash deploy/compose-compat.sh ${CONTAINER_ENGINE:-podman} compose --env-file /dev/null -f deploy/compose.yaml}"
read -r -a ENGINE_CMD <<<"${CONTAINER_ENGINE:-podman}"

# Flattens the application YAML into path=value lines for its documented
# scalar settings. Compose models are read structurally as JSON instead.
flatten_yaml() {
	awk '
	function trim(s) { sub(/^[ \t]+/, "", s); sub(/[ \t]+$/, "", s); return s }
	function unq(s) { if (s ~ /^".*"$/ || s ~ /^\047.*\047$/) return substr(s, 2, length(s) - 2); sub(/[ \t]+#.*$/, "", s); return s }
	function path(   i, p) { p = ""; for (i = 1; i <= n; i++) p = p (p == "" ? "" : ".") key[i]; return p }
	/^[ \t]*(#.*)?$/ || /^---/ || /^\.\.\./ { next }
	{
		line = $0; match(line, /^ */); ind = RLENGTH; rest = substr(line, ind + 1)
		while (rest ~ /^-( |$)/) {
			while (n > 0 && (ind_[n] > ind || (ind_[n] == ind && !(cont[n] && !item[n])))) n--
			p = path(); idx = cnt[p]++
			n++; key[n] = idx; ind_[n] = ind; cont[n] = 1; item[n] = 1
			sub(/^- */, "", rest); ind = ind + 2
			if (rest == "") next
		}
		if (match(rest, /^("[^"]*"|\047[^\047]*\047|[^ "\047:][^:]*):( |$)/)) {
			k = substr(rest, 1, RLENGTH); sub(/:( )?$/, "", k); k = unq(trim(k))
			v = unq(trim(substr(rest, RLENGTH + 1)))
			while (n > 0 && ind_[n] >= ind && !(item[n] && ind_[n] < ind)) n--
			n++; key[n] = k; ind_[n] = ind; cont[n] = (v == ""); item[n] = 0
			if (v != "") print path() "=" v
		} else if (n > 0 && item[n]) {
			print path() "=" unq(trim(rest))
		}
	}'
}
yget() { local k; k="$(printf '%s' "$2" | sed 's/[.[\*^$/]/\\&/g')"; sed -n "/^$k=/{s/^$k=//;p;q;}" "$1"; }
nonnull() { [ -n "$1" ] && [ "$1" != null ]; }

# Use the same normalized JSON contract as the library lifecycle and bind
# preparation. Never silently fall back to a provider-specific YAML layout.
model_get() {
	jq -r --arg path "$1" '
		getpath($path | split(".") | map(if test("^[0-9]+$") then tonumber else . end)) |
		if . == null then empty else tostring end
	' "$TMP/compose.json"
}
render_compose() {
	COMPOSE_PROFILES="$1" bash deploy/compose-model.sh render -- "${COMPOSE_CMD[@]}" >"$TMP/compose.json" ||
		die "cannot read effective Compose model for profiles '$1'; nothing was changed"
}
render_compose "$PROFILES"
PROJECT="$(model_get name)"
[ -n "$PROJECT" ] || die "cannot determine the Compose project name"

for s in "${SERVICES[@]}"; do
	nonnull "$(model_get "services.$s.image")" || die "service $s is missing from the rendered Compose configuration"
done
for s in postgres postgres-booru nats; do
	case " ${SERVICES[*]} " in *" $s "*) ;; *)
		! nonnull "$(model_get "services.$s.image")" || die "service $s is rendered although it was not selected (check COMPOSE_PROFILES in an override)"
		;;
	esac
done

# Resolve the actual application bind, not a guessed default. A missing or
# unreadable file is a configuration error, not an unconfigured database.
CONFIG_FILE="$(bash deploy/compose-model.sh bind-path "$TMP/compose.json" api /etc/booeluo/config.yaml -- "${COMPOSE_CMD[@]}")" ||
	die "cannot read the application configuration; nothing was changed"
flatten_yaml <"$CONFIG_FILE" >"$TMP/config.flat"

REFUSALS=()
WARNINGS=()
refuse() { REFUSALS+=("$*"); }
warn() { WARNINGS+=("$*"); }

env_of() { local v; v="$(model_get "services.$1.environment.$2")"; nonnull "$v" && printf '%s' "$v" || true; }
cfg() { yget "$TMP/config.flat" "$1"; }
# rendered: the service is part of the rendered stack (opt-in services such
# as worker-ingestion and worker-metadata appear only with their profile).
rendered() { [ "$1" = migrate ] || nonnull "$(model_get "services.$1.image")"; }

# Hosts of a NATS URL list (user info removed).
nats_hosts() { printf '%s\n' "$1" | tr ',' '\n' | sed -E 's#^[a-z]+://##; s#^[^@/]*@##; s#[:/].*$##'; }
redact_url() { printf '%s' "$1" | sed -E 's#://[^@/,]*@#://***@#g'; }

# Processing PostgreSQL: baseline and module host per role.
declare -A MODULE_OF=([api]=API [coordinator]=COORDINATOR [outbox]=OUTBOX [worker-embedding]=EMBEDDING [worker-ingestion]=INGESTION [worker-metadata]=METADATA)
declare -A CFGKEY_OF=([api]=api [coordinator]=coordinator [outbox]=outbox [worker-embedding]=embedding [worker-ingestion]=ingestion [worker-metadata]=metadata)
PG_LINES=()
for role in migrate api coordinator outbox worker-embedding worker-ingestion worker-metadata; do
	rendered "$role" || continue
	host="$(env_of "$role" BOOELUO_POSTGRES_HOST)"; src="env BOOELUO_POSTGRES_HOST"
	[ -n "$host" ] || { host="$(cfg postgres.host)"; src="config postgres.host"; }
	port="$(env_of "$role" BOOELUO_POSTGRES_PORT)"; [ -n "$port" ] || port="$(cfg postgres.port)"
	if [ -z "$host" ]; then
		if [ -n "$(env_of "$role" BOOELUO_POSTGRES_CNPG_SECRET_DIR)$(cfg postgres.cnpg_secret_dir)" ]; then
			host="(from cnpg_secret_dir, not inspected)"; src="secret directory"
		else
			host="(not configured)"; src="nothing"
		fi
	fi
	line="$role: $host${port:+:$port} [$src]"
	mod="${MODULE_OF[$role]:-}"
	if [ -n "$mod" ]; then
		mh="$(env_of "$role" "BOOELUO_${mod}_POSTGRES_HOST")"; msrc="env BOOELUO_${mod}_POSTGRES_HOST"
		[ -n "$mh" ] || { mh="$(cfg "${CFGKEY_OF[$role]}.postgres.host")"; msrc="config ${CFGKEY_OF[$role]}.postgres.host"; }
		if [ -n "$mh" ]; then
			line="$role: $mh [$msrc; baseline $host]"
			case "$mh" in
			postgres-booru) refuse "$role would connect to postgres-booru: the Booru server is never a Processing target" ;;
			postgres) [ "$PG" -ge 1 ] || refuse "$role: $msrc is the bundled service 'postgres' but POSTGRES_INSTANCES=0 starts no local PostgreSQL" ;;
			*) [ "$PG" -ge 1 ] && warn "$role: module host '$mh' differs from the bundled 'postgres'; it must be an alias of the same logical Processing database" ;;
			esac
		fi
	fi
	PG_LINES+=("$line")
	case "$PG:$host" in
	0:postgres | 0:postgres-booru) refuse "$role: effective PostgreSQL host is the bundled service '$host' ($src) but POSTGRES_INSTANCES=0 starts no local PostgreSQL; set BOOELUO_POSTGRES_HOST (or postgres.host in BOOELUO_CONFIG_FILE) to the external server" ;;
	0:"(not configured)") refuse "$role: no PostgreSQL host is configured for POSTGRES_INSTANCES=0 (external)" ;;
	0:*) ;;
	*:postgres) ;;
	*:"(from cnpg_secret_dir, not inspected)") refuse "$role: PostgreSQL host comes from a secret directory and cannot be confirmed as the local server; use POSTGRES_INSTANCES=0 for external targets" ;;
	*) refuse "$role: effective PostgreSQL host is '$host' ($src), not the local server 'postgres' that POSTGRES_INSTANCES=$PG starts; use POSTGRES_INSTANCES=0 for an external Processing database" ;;
	esac
done

# Processing PostgreSQL login roles (docs/operations.md#processing-database-roles):
# migrate uses the migration role, the long-running roles the runtime role;
# the administrator is only for provisioning. A role logging in as the
# administrator is the legacy superuser mode (deploy/postgres/compose.legacy-superuser.yaml).
PG_ADMIN_USER="${BOOELUO_POSTGRES_ADMIN_USER:-booeluo_processing}"
USER_LINES=()
LEGACY_ROLES=()
for role in migrate api coordinator outbox worker-embedding worker-ingestion worker-metadata; do
	rendered "$role" || continue
	u="$(env_of "$role" BOOELUO_POSTGRES_USER)"; src="env"
	[ -n "$u" ] || { u="$(cfg postgres.user)"; src="config postgres.user"; }
	mod="${MODULE_OF[$role]:-}"
	if [ -n "$mod" ]; then
		mu="$(env_of "$role" "BOOELUO_${mod}_POSTGRES_USER")"
		[ -n "$mu" ] || mu="$(cfg "${CFGKEY_OF[$role]}.postgres.user")"
		[ -z "$mu" ] || { u="$mu"; src="module override"; }
	fi
	USER_LINES+=("$role: ${u:-(not configured)} [$src]")
	[ "$u" != "$PG_ADMIN_USER" ] || LEGACY_ROLES+=("$role")
done
if [ "${#LEGACY_ROLES[@]}" -gt 0 ]; then
	warn "LEGACY SUPERUSER MODE: ${LEGACY_ROLES[*]} log(s) in as the administrator '$PG_ADMIN_USER' (no ownership isolation); adopt the installation with make processing-db-provision ADOPT_OWNER=$PG_ADMIN_USER and remove the legacy overlay (docs/operations.md#adopting-an-existing-installation)"
fi

# NATS for the roles that use it.
NATS_LINES=()
for role in migrate outbox worker-embedding worker-ingestion worker-metadata; do
	rendered "$role" || continue
	url="$(env_of "$role" BOOELUO_NATS_URL)"; src="env BOOELUO_NATS_URL"
	[ -n "$url" ] || { url="$(cfg nats.url)"; src="config nats.url"; }
	if [ -z "$url" ]; then
		NATS_LINES+=("$role: (not configured)")
		refuse "$role: no NATS URL is configured"
		continue
	fi
	NATS_LINES+=("$role: $(redact_url "$url") [$src]")
	local_ref=0; ext_ref=0
	while read -r h; do [ "$h" = nats ] && local_ref=1 || ext_ref=1; done < <(nats_hosts "$url")
	if [ "$NATS" -eq 0 ] && [ "$local_ref" -eq 1 ]; then
		refuse "$role: NATS URL ($src) names the bundled service 'nats' but NATS_INSTANCES=0 starts no local NATS; set BOOELUO_NATS_URL to the external server"
	fi
	if [ "$NATS" -eq 1 ] && [ "$ext_ref" -eq 1 ]; then
		refuse "$role: NATS URL ($src) is not the local server 'nats' that NATS_INSTANCES=1 starts; use NATS_INSTANCES=0 for an external broker"
	fi
done

# Booru (native database; consumed by B2's Moebooru deployment, never by a
# Processing role). Only the invoking environment and the config file count.
if [ -n "${BOOELUO_BOORU_POSTGRES_HOST:-}" ]; then BOORU_HOST="$BOOELUO_BOORU_POSTGRES_HOST"; BOORU_SRC="env BOOELUO_BOORU_POSTGRES_HOST"
else BOORU_HOST="$(cfg booru.postgres.host)"; BOORU_SRC="config booru.postgres.host"; fi
case "$PG:$BOORU_HOST" in
2:) BOORU_LINE="postgres-booru:5432 (the make booru-* targets select it from this recorded topology; tools that read booru.postgres directly need booru.postgres.host: postgres-booru; database 'moebooru': make booru-provision)" ;;
2:postgres-booru) BOORU_LINE="postgres-booru:5432 [$BOORU_SRC] (database 'moebooru': make booru-provision)" ;;
2:*) BOORU_LINE="$BOORU_HOST [$BOORU_SRC]"
	refuse "Booru PostgreSQL is configured as '$BOORU_HOST' ($BOORU_SRC) but POSTGRES_INSTANCES=2 starts a local Booru server nobody would use; use POSTGRES_INSTANCES=1 (or 0) with an external Booru database, or unset it" ;;
1:postgres-booru | 0:postgres-booru | 0:postgres)
	BOORU_LINE="$BOORU_HOST [$BOORU_SRC]"
	refuse "Booru PostgreSQL is the bundled service '$BOORU_HOST' ($BOORU_SRC) but POSTGRES_INSTANCES=$PG does not start it" ;;
1: | 1:postgres) BOORU_LINE="postgres:5432 (shared local server; separate database 'moebooru': make booru-provision)" ;;
1:*) BOORU_LINE="$BOORU_HOST [$BOORU_SRC] (external; the local server serves Processing only)" ;;
0:) BOORU_LINE="external, not configured (set booru.postgres for make booru-provision)" ;;
0:*) BOORU_LINE="$BOORU_HOST [$BOORU_SRC] (external)" ;;
esac

# Keep infrastructure and the API on loopback. A TLS ingress can also
# publish on a specific private IPv4 address for LAN clients.
is_private_ipv4() {
	local octet='(25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])'
	[[ $1 =~ ^(10\.$octet|172\.(1[6-9]|2[0-9]|3[01])|192\.168)\.$octet\.$octet$ ]]
}
ingress_tls="$(model_get services.ingress.environment.BOOELUO_INGRESS_TLS)"
declare -A PORT_OF=()
# Docker Compose JSON normalizes short and long port declarations. Inspect
# every mapping for a relevant target; never interpret unknown shapes as
# "not published", or overlook a second mapping to a non-loopback address.
declare -A SEEN_PORT=()
for pair in postgres:5432 postgres-booru:5432 nats:4222 api:8080 ingress:8080; do
	svc="${pair%%:*}"; tp="${pair#*:}"
	nonnull "$(model_get "services.$svc.image")" || continue
	ports="$(jq -r --arg svc "$svc" --arg target "$tp" '
		(.services[$svc].ports // []) |
		if type != "array" or any(.[]; type != "object" or .target == null)
		then error("unsupported port model")
		else .[] | select((.target | tostring) == $target) | "\(.host_ip // ""):\(.published // "")"
		end
	' "$TMP/compose.json" 2>/dev/null)" || die "cannot inspect published ports for $svc"
	PORT_OF[$svc]="not published"
	[ -n "$ports" ] || continue
	PORT_OF[$svc]=""
	while IFS= read -r hp; do
		PORT_OF[$svc]="${PORT_OF[$svc]:+${PORT_OF[$svc]}, }$hp"
		case "$hp" in
			127.0.0.1:* | localhost:*) ;;
			*)
				if [[ $svc != ingress || $ingress_tls != true ]] || ! is_private_ipv4 "${hp%:*}"; then
					refuse "$svc is published on '$hp', not on 127.0.0.1 (only TLS ingress may bind a private IPv4 address)"
				fi
				;;
		esac
		[[ ${hp##*:} =~ ^[0-9]+$ ]] || refuse "$svc has an unsupported published port mapping '$hp'"
		if [ -n "${SEEN_PORT[$hp]:-}" ]; then
			refuse "$svc and ${SEEN_PORT[$hp]} would both publish $hp (set distinct BOOELUO_*_HOST_PORT values)"
		fi
		SEEN_PORT[$hp]="$svc"
	done <<<"$ports"
done

# ---------------------------------------------------------------- render action
if [ "$ACTION" = render ]; then
	if [ "${#REFUSALS[@]}" -gt 0 ]; then
		printf 'bootstrap: refused: %s\n' "${REFUSALS[@]}" >&2
		exit 3
	fi
	echo "bootstrap render: POSTGRES_INSTANCES=$PG NATS_INSTANCES=$NATS profiles='${PROFILES}' project=$PROJECT services: ${SERVICES[*]:-(none)} ok"
	exit 0
fi

# ------------------------------------------------------- state and volume drift
# volume_exists: 0 when present, 1 when absent; any other engine failure
# aborts (an unreachable engine must not look like "no volumes").
volume_exists() {
	local out
	if out="$("${ENGINE_CMD[@]}" volume inspect "$1" 2>&1 >/dev/null)"; then return 0; fi
	case "$out" in *"no such volume"* | *"No such volume"*) return 1 ;; esac
	die "cannot inspect volume $1 with ${ENGINE_CMD[*]}: $out"
}
V_PG="${PROJECT}_postgres-data"; V_BOORU="${PROJECT}_postgres-booru-data"; V_NATS="${PROJECT}_nats-data"
declare -A VOL=()
for v in "$V_PG" "$V_BOORU" "$V_NATS"; do volume_exists "$v" && VOL[$v]=exists || VOL[$v]=absent; done

# Repeat the infrastructure guard during install apply (not just its plan).
# Never turn a convenience install into adoption or interrupted recovery.
FRESH_ONLY="${BOOTSTRAP_FRESH_ONLY:-0}"
case "$FRESH_ONLY" in 0 | 1) ;; *) usage_error "BOOTSTRAP_FRESH_ONLY must be 0 or 1" ;; esac
if [ "$FRESH_ONLY" = 1 ]; then
    { [ "$ACTION" = apply ] || [ "$ACTION" = validate ]; } || usage_error "fresh-only mode is an apply operation"
    [ "$HAVE_STATE" = 0 ] && [ ! -L "$STATE" ] || refuse "fresh install requires no recorded state"
    [ "$PG" -ge 1 ] && [ "$NATS" = 1 ] || refuse "fresh install requires local PostgreSQL and NATS"
    [ "${BOOTSTRAP_TRANSITION:-0}" = 0 ] && [ "${BOOTSTRAP_RECOVER:-0}" = 0 ] || refuse "fresh install cannot adopt, transition or recover an existing stack"
    for v in "$V_PG" "$V_BOORU" "$V_NATS"; do
        [ "${VOL[$v]}" = absent ] || refuse "fresh install requires an absent infrastructure volume: $v already exists"
    done
fi

TRANSITION="${BOOTSTRAP_TRANSITION:-0}"
case "$TRANSITION" in 0 | 1) ;; *) usage_error "BOOTSTRAP_TRANSITION must be 0 or 1" ;; esac
RECOVER="${BOOTSTRAP_RECOVER:-0}"
case "$RECOVER" in 0 | 1) ;; *) usage_error "BOOTSTRAP_RECOVER must be 0 or 1" ;; esac
if [ "$RECOVER" = 1 ]; then
    { [ "$ACTION" = apply ] || [ "$ACTION" = validate ]; } || usage_error "recovery is an explicit apply operation"
    [ "$HAVE_STATE" = 0 ] || refuse "bootstrap-recover is only for an interrupted first bootstrap; recorded topology already exists"
    [ "$TRANSITION" = 0 ] || refuse "bootstrap-recover cannot be combined with BOOTSTRAP_TRANSITION"
    [ "${#SERVICES[@]}" -gt 0 ] || refuse "bootstrap-recover requires local infrastructure"
    warn "explicit recovery: selected local containers will be recreated; volumes and credentials are preserved; local Processing roles will be provisioned without ownership adoption"
fi
TRANSITIONS=()
transition_or_refuse() { if [ "$TRANSITION" = 1 ]; then TRANSITIONS+=("$*"); else refuse "$* (set BOOTSTRAP_TRANSITION=1 only after a separate transition/backup plan; no data is ever migrated or deleted)"; fi; }

if [ "$HAVE_STATE" = 1 ]; then
	[ "$S_PROJECT" = "$PROJECT" ] || refuse "state file $STATE belongs to Compose project '$S_PROJECT', not '$PROJECT' (use that project or a separate BOOELUO_BOOTSTRAP_STATE)"
	[ "$S_SECRETS" = "$SECRETS_DIR" ] || refuse "state file records secrets directory '$S_SECRETS' but BOOELUO_SECRETS_DIR resolves to '$SECRETS_DIR'"
	if [ "$S_PG" != "$PG" ] || [ "$S_NATS" != "$NATS" ]; then
		transition_or_refuse "count change: recorded POSTGRES_INSTANCES=$S_PG NATS_INSTANCES=$S_NATS, requested POSTGRES_INSTANCES=$PG ($PG_SRC) NATS_INSTANCES=$NATS ($NATS_SRC)"
	fi
	# Recorded local servers whose data volume disappeared: starting would
	# create an empty database under existing clients.
	[ "$S_PG" -ge 1 ] && [ "$PG" -ge 1 ] && [ "${VOL[$V_PG]}" = absent ] && transition_or_refuse "volume $V_PG of the recorded postgres server is missing (starting would create an empty database)"
	[ "$S_PG" -eq 2 ] && [ "$PG" -eq 2 ] && [ "${VOL[$V_BOORU]}" = absent ] && transition_or_refuse "volume $V_BOORU of the recorded postgres-booru server is missing (starting would create an empty database)"
	[ "$S_NATS" -eq 1 ] && [ "$NATS" -eq 1 ] && [ "${VOL[$V_NATS]}" = absent ] && transition_or_refuse "volume $V_NATS of the recorded nats server is missing (starting would create an empty broker store)"
fi
# Without a state file, existing volumes imply a topology (e.g. a stack
# started earlier with `make compose-up`); a different count is a change.
if [ "${VOL[$V_BOORU]}" = exists ] && [ "${VOL[$V_PG]}" = absent ]; then vpg="inconsistent (only $V_BOORU)"
elif [ "${VOL[$V_BOORU]}" = exists ]; then vpg=2
elif [ "${VOL[$V_PG]}" = exists ]; then vpg=1
else vpg=""; fi
if [ "$HAVE_STATE" = 0 ]; then
	[ -z "$vpg" ] || [ "$vpg" = "$PG" ] || transition_or_refuse "no state is recorded, but existing volumes imply POSTGRES_INSTANCES=$vpg while POSTGRES_INSTANCES=$PG was requested"
	[ "${VOL[$V_NATS]}" = absent ] || [ "$NATS" = 1 ] || transition_or_refuse "no state is recorded, but existing volume $V_NATS implies NATS_INSTANCES=1 while NATS_INSTANCES=0 was requested"
	[ -z "$vpg$( [ "${VOL[$V_NATS]}" = exists ] && echo x)" ] || warn "no state is recorded; adopting the existing volumes of project $PROJECT"
else
	[ "$PG" -ge 1 ] || [ "${VOL[$V_PG]}" = absent ] || warn "volume $V_PG is kept but unused with POSTGRES_INSTANCES=0"
	[ "$PG" -eq 2 ] || [ "${VOL[$V_BOORU]}" = absent ] || warn "volume $V_BOORU is kept but unused with POSTGRES_INSTANCES=$PG"
	[ "$NATS" -eq 1 ] || [ "${VOL[$V_NATS]}" = absent ] || warn "volume $V_NATS is kept but unused with NATS_INSTANCES=0"
fi

# ---------------------------------------------------------------------- secrets
SECRET_NAMES=()
declare -A SECRET_MODE=()
[ "$PG" -ge 1 ] && { SECRET_NAMES+=(postgres_password); SECRET_MODE[postgres_password]=generate; }
[ "$PG" -eq 0 ] && { SECRET_NAMES+=(postgres_password); SECRET_MODE[postgres_password]=external; }
# Migration and runtime role passwords. Generated add-only for a local server
# even next to an initialized volume: a role that does not exist yet is
# created with the file's password by provisioning, and an existing role whose
# password differs is reported by provisioning's login test (never rotated).
for n in postgres_migrator_password postgres_app_password; do
	SECRET_NAMES+=("$n")
	if [ "$PG" -ge 1 ]; then SECRET_MODE[$n]=generate-role; else SECRET_MODE[$n]=external; fi
done
[ "$PG" -eq 2 ] && { SECRET_NAMES+=(booru_postgres_password); SECRET_MODE[booru_postgres_password]=generate; }
[ "$NATS" -eq 1 ] && { SECRET_NAMES+=(nats_password); SECRET_MODE[nats_password]=generate; }
[ "$NATS" -eq 0 ] && { SECRET_NAMES+=(nats_password); SECRET_MODE[nats_password]=external; }
declare -A SECRET_VOLUME=([postgres_password]="$V_PG" [booru_postgres_password]="$V_BOORU" [nats_password]="$V_NATS")
for n in "${SECRET_NAMES[@]}"; do
	if [ -e "$SECRETS_DIR/$n" ] && [ ! -s "$SECRETS_DIR/$n" ]; then
		refuse "$SECRETS_DIR/$n exists but is empty; restore the password of the existing server (bootstrap never overwrites a secret)"
	fi
	if [ "${SECRET_MODE[$n]}" = generate ] && [ ! -e "$SECRETS_DIR/$n" ] && [ "${VOL[${SECRET_VOLUME[$n]}]}" = exists ]; then
		transition_or_refuse "$SECRETS_DIR/$n is missing but volume ${SECRET_VOLUME[$n]} is already initialized: a new random password would not match it; restore the original secret file"
	fi
	[ "${SECRET_MODE[$n]}" = external ] && [ ! -e "$SECRETS_DIR/$n" ] && warn "$SECRETS_DIR/$n is missing: put the external server's password there before make compose-up (bootstrap never generates it for an external target)"
done

# ------------------------------------------------------------------- the plan
print_plan() {
	local title="$1" n v s
	echo "$title"
	echo "  counts:          POSTGRES_INSTANCES=$PG ($PG_SRC)  NATS_INSTANCES=$NATS ($NATS_SRC)"
	echo "                   (local servers, not databases, schemas or replicas; no HA)"
	echo "  compose project: $PROJECT"
	echo "  profiles:        ${PROFILES:-(none: external services only)}"
	if [ "$HAVE_STATE" = 1 ]; then
		echo "  state file:      $STATE (records POSTGRES_INSTANCES=$S_PG NATS_INSTANCES=$S_NATS, project $S_PROJECT)"
	else
		echo "  state file:      $STATE (absent; written by apply)"
	fi
	echo "  local servers:"
	[ "${#SERVICES[@]}" -gt 0 ] || echo "    (none)"
	for s in "${SERVICES[@]}"; do
		case "$s" in
		postgres) echo "    postgres        Processing PostgreSQL   ${PORT_OF[postgres]:-}  volume $V_PG (${VOL[$V_PG]})" ;;
		postgres-booru) echo "    postgres-booru  Booru PostgreSQL        ${PORT_OF[postgres-booru]:-}  volume $V_BOORU (${VOL[$V_BOORU]})" ;;
		nats) echo "    nats            JetStream               ${PORT_OF[nats]:-}  volume $V_NATS (${VOL[$V_NATS]})" ;;
		esac
	done
	echo "  Processing PostgreSQL endpoints (per role):"
	for v in "${PG_LINES[@]}"; do echo "    $v"; done
	echo "  Processing NATS endpoints:"
	for v in "${NATS_LINES[@]}"; do echo "    $v"; done
	echo "  Processing PostgreSQL login roles (administrator '$PG_ADMIN_USER' only for provisioning):"
	for v in "${USER_LINES[@]}"; do echo "    $v"; done
	if [ "$PG" -ge 1 ] && [ "${VOL[$V_PG]}" = absent ]; then
		echo "    role provisioning: automatic after postgres is healthy (new volume $V_PG)"
	elif [ "$PG" -ge 1 ] && [ "$RECOVER" = 1 ]; then
		echo "    role provisioning: explicit recovery (no ownership adoption)"
	elif [ "$PG" -ge 1 ]; then
		echo "    role provisioning: NOT automatic (existing volume $V_PG): run make processing-db-provision explicitly"
	else
		echo "    role provisioning: external server: make processing-db-provision (administrator secret) or your DBA"
	fi
	echo "  Booru PostgreSQL (native, B2; never passed to Processing roles):"
	echo "    $BOORU_LINE"
	echo "  secret files (names only; never rotated or overwritten):"
	for n in "${SECRET_NAMES[@]}"; do
		if [ -e "$SECRETS_DIR/$n" ]; then s=exists
		elif [ "${SECRET_MODE[$n]}" != external ]; then s="will be created (random)"
		else s="MISSING (external credential, provide it)"; fi
		echo "    $SECRETS_DIR/$n: $s"
	done
	echo "  not done here: database/role provisioning for Moebooru (B2 hook), migrations and roles (make compose-up)"
	for v in "${TRANSITIONS[@]}"; do echo "  TRANSITION (BOOTSTRAP_TRANSITION=1): $v; volumes are kept, nothing is migrated"; done
	for v in "${WARNINGS[@]}"; do echo "  warning: $v"; done
	for v in "${REFUSALS[@]}"; do echo "  REFUSED: $v"; done
}

if [ "$ACTION" = check ]; then
	[ "$HAVE_STATE" = 1 ] || { echo "bootstrap check: no state recorded at $STATE; nothing to check"; exit 0; }
	if [ "${#REFUSALS[@]}" -gt 0 ]; then
		print_plan "booeluo bootstrap check: the recorded topology does not match the current environment" >&2
		exit 3
	fi
	for v in "${WARNINGS[@]}"; do echo "bootstrap check: warning: $v" >&2; done
	echo "bootstrap check: POSTGRES_INSTANCES=$PG NATS_INSTANCES=$NATS profiles='$PROFILES' project=$PROJECT ok"
	exit 0
fi

if [ "$ACTION" = plan ]; then
	print_plan "booeluo bootstrap plan (nothing is changed)"
	[ "${#REFUSALS[@]}" -eq 0 ] || { echo "apply would be refused"; exit 3; }
	exit 0
fi

# ----------------------------------------------------------- validate and apply
# The requested counts and recorded topology, not the previous Makefile
# profiles, determine the effective infrastructure. Preserve the early input
# and topology refusals, then run the common gate before any mutation.
print_plan "booeluo bootstrap $ACTION"
if [ "${#REFUSALS[@]}" -gt 0 ]; then
	echo "bootstrap: refused; nothing was changed" >&2
	exit 3
fi

COMPOSE_PROFILES="$PROFILES" bash deploy/deployment-check.sh "bootstrap-$ACTION" "${ENGINE_CMD[0]}" go none wait -- "${COMPOSE_CMD[@]}" ||
    die "pre-deployment validation failed; nothing was changed"
if [ "$ACTION" = validate ]; then
    echo "bootstrap: validation complete (no containers, volumes or secrets changed)"
    exit 0
fi

# Prepare the selected infrastructure and local provisioner's built-in binds
# before creating any credentials or containers. Plan/validate exited above.
if [ "${#SERVICES[@]}" -gt 0 ]; then
    bind_services=("${SERVICES[@]}")
    bind_profiles="$PROFILES"
    if [ "$PG" -ge 1 ]; then
        bind_services+=(db-provision)
        bind_profiles="$PROFILES,provision"
    fi
    COMPOSE_PROFILES="$bind_profiles" CONTAINER_ENGINE="${ENGINE_CMD[0]}" \
        bash deploy/bind-files.sh "${bind_services[@]}" -- "${COMPOSE_CMD[@]}" ||
        die "bind preparation failed; state not recorded"
fi

# Secrets: shared add-only generator and SELinux/DAC preflight. Missing
# external credentials remain explicit operator input, not random values.
GENERATED=()
for n in "${SECRET_NAMES[@]}"; do
    [ "${SECRET_MODE[$n]}" = external ] || GENERATED+=("$n")
done
bash deploy/secret-files.sh init "$SECRETS_DIR" "${GENERATED[@]}" || die "secret preparation failed; state not recorded"
bash deploy/secret-files.sh prepare-existing "$SECRETS_DIR" "${SECRET_NAMES[@]}" || die "secret preparation failed; state not recorded"

# Moebooru database/role provisioning (a separate `moebooru` database owned
# by moebooru_owner, runtime login moebooru_app, on postgres or
# postgres-booru) is its own explicit, privileged step after the server is
# healthy: `make booru-provision` (deploy/moebooru/booru.mk, docs/booru.md).
# It is never done by bootstrap or an init script.

if [ "${#SERVICES[@]}" -gt 0 ]; then
	echo "starting ${SERVICES[*]} (profiles $PROFILES) and waiting until healthy"
    # A normal bootstrap is add-only. Some Compose providers consider an
    # unchanged Podman service config different and would recreate it on up.
    # Explicit recovery may recreate selected containers; upgrades use the
    # separate lifecycle upgrade path.
    RECREATE=(--no-recreate)
    [ "$RECOVER" != 1 ] || RECREATE=(--force-recreate --no-deps)
    COMPOSE_PROFILES="$PROFILES" "${COMPOSE_CMD[@]}" up -d --wait --wait-timeout "${BOOTSTRAP_WAIT_TIMEOUT:-180}" "${RECREATE[@]}" "${SERVICES[@]}" ||
        die "starting ${SERVICES[*]} failed; state not recorded. Inspect the selected engine's service logs (and SELinux AVCs); after fixing, use make bootstrap-recover for interrupted first bootstrap. Existing volumes and secrets are kept. See docs/operations.md#interrupted-first-bootstrap"
else
	echo "no local servers selected; nothing to start (external PostgreSQL and NATS)"
fi

# Processing database roles (deploy/postgres/provision.sh). Automatic only on
# a postgres volume this apply initialized: a new, empty server has nothing to
# adopt, and its administrator secret was just created here. An existing
# server (possibly a P0 installation owned by the superuser) is never changed
# implicitly; the explicit step is printed instead.
PROVISION_HINT=""
if [ "$PG" -ge 1 ] && [ "$RECOVER" = 1 ]; then
    echo "recovering local Processing database roles (db-provision, no ownership adoption)"
    # Override only the selected local server and deny an inherited adoption
    # request, including one in an override. Never provision an external DB.
    COMPOSE_PROFILES="${PROFILES:+$PROFILES,}provision" "${COMPOSE_CMD[@]}" run --rm --no-deps -T -e PROVISION_HOST=postgres -e PROVISION_PORT=5432 -e PROVISION_ADOPT_OWNER= db-provision apply ||
        die "recovery provisioning failed; state not recorded. Inspect the database error; keep existing secrets and volumes"
elif [ "$PG" -ge 1 ] && [ "${VOL[$V_PG]}" = absent ]; then
	echo "provisioning the Processing database roles on the new server (db-provision)"
	COMPOSE_PROFILES="${PROFILES:+$PROFILES,}provision" "${COMPOSE_CMD[@]}" run --rm --no-deps -T db-provision apply ||
		die "provisioning the Processing database roles failed; state not recorded. Fix the cause and run make processing-db-provision (idempotent), then make bootstrap again"
elif [ "$PG" -ge 1 ]; then
	PROVISION_HINT="existing postgres volume $V_PG: database roles are not provisioned implicitly; run make processing-db-provision (an installation from before the least-privilege roles needs ADOPT_OWNER=$PG_ADMIN_USER; docs/operations.md#adopting-an-existing-installation)"
else
	PROVISION_HINT="external PostgreSQL: provision the migration and runtime roles with make processing-db-provision (administrator password in postgres_password) or have them created as documented (docs/operations.md#processing-database-roles)"
fi

# Record the applied topology (atomic replace; unchanged content is not rewritten).
vols=""
[ "$PG" -ge 1 ] && vols="$V_PG"
[ "$PG" -eq 2 ] && vols="$vols,$V_BOORU"
[ "$NATS" -eq 1 ] && vols="${vols:+$vols,}$V_NATS"
{
	echo "# booeluo bootstrap state: written by deploy/bootstrap.sh apply; do not edit."
	echo "# Delete it only together with a deliberate topology change (docs/operations.md#bootstrap)."
	echo "version=1"
	echo "project=$PROJECT"
	echo "postgres_instances=$PG"
	echo "nats_instances=$NATS"
	echo "profiles=$PROFILES"
	echo "secrets_dir=$SECRETS_DIR"
	echo "volumes=$vols"
	echo "created_at=${S_CREATED:-$(date -u +%Y-%m-%dT%H:%M:%SZ)}"
} >"$TMP/state"
if [ "$HAVE_STATE" = 1 ] && cmp -s "$TMP/state" "$STATE"; then
	echo "state $STATE unchanged"
else
	mkdir -p -- "$(dirname "$STATE")"
	cp "$TMP/state" "$STATE.tmp.$$" && chmod 600 "$STATE.tmp.$$" && mv -f "$STATE.tmp.$$" "$STATE"
	echo "recorded state in $STATE"
fi
[ -z "$PROVISION_HINT" ] || echo "bootstrap: note: $PROVISION_HINT"
echo "bootstrap complete. Next: make compose-up (uses the recorded profiles '$PROFILES')"
