#!/bin/bash
# Deploy the OECD bulk mirror refresher to Cloud Run in prod-fin-observatory.
#
# Creates or updates, in order:
#   - the APIs the job needs;
#   - service account oda-mirror-refresher, with secretAccessor on the two R2 secrets;
#   - service account oda-mirror-builder, which Cloud Build runs as, with log writing, push
#     to Artifact Registry repository cloud-run-source-deploy, and read on the source bucket;
#   - the refresher image, built by Cloud Build from mirror/cloudrun/Dockerfile and tagged
#     with the commit;
#   - Cloud Run job oda-mirror-refresh, running that image;
#   - service account oda-mirror-scheduler, with run.invoker on the job;
#   - Cloud Scheduler job oda-mirror-refresh-daily, which runs the job at 05:30 UTC;
#   - log-based counter metric oda_mirror_manifest_published, counting the JSON line
#     the refresher prints when it publishes the manifest with every dataset refreshed;
#   - the alert policies in policy-*.json, matched to existing policies by displayName;
#   - one execution of the job, without waiting for it.
# Running it again updates each resource in place.
#
# The "Job not succeeding" policy fires when that metric has had no points in 24 hours
# for 12 hours running, which is true of a job that has never run, so the script starts
# one at the end.
#
# The image is built from origin/main. The script refuses to run unless the checkout is
# clean and HEAD is origin/main; --allow-unclean builds from the working tree as it is.
#
# Usage: mirror/cloudrun/deploy.sh [--dry-run] [--allow-unclean]
#   --dry-run        print every gcloud command and run none of them
#   --allow-unclean  build from the working tree even if it is dirty or not origin/main
set -euo pipefail

PROJECT="prod-fin-observatory"
REGION="europe-west1"
JOB="oda-mirror-refresh"
SCHEDULER_JOB="oda-mirror-refresh-daily"
SCHEDULE="30 5 * * *"
RUNNER_SA_NAME="oda-mirror-refresher"
SCHEDULER_SA_NAME="oda-mirror-scheduler"
BUILDER_SA_NAME="oda-mirror-builder"
IMAGE_REPO="cloud-run-source-deploy"
SECRET_ACCESS_KEY_ID="oda-mirror-r2-access-key-id"
SECRET_SECRET_ACCESS_KEY="oda-mirror-r2-secret-access-key"
R2_ACCOUNT_ID="8b994c58b2ba94f032bbe3bc3fd97d52"
# Must match PUBLISHED_EVENT in scripts/mirror/refresh_oecd_mirror.py and the
# metric name in policy-not-succeeding.json.
PUBLISHED_METRIC="oda_mirror_manifest_published"

RUNNER_SA="$RUNNER_SA_NAME@$PROJECT.iam.gserviceaccount.com"
SCHEDULER_SA="$SCHEDULER_SA_NAME@$PROJECT.iam.gserviceaccount.com"
BUILDER_SA="$BUILDER_SA_NAME@$PROJECT.iam.gserviceaccount.com"
BUILD_BUCKET="gs://${PROJECT}_cloudbuild"
RUN_URI="https://run.googleapis.com/v2/projects/$PROJECT/locations/$REGION/jobs/$JOB:run"

# The files the image needs, relative to the repository root.
SOURCE_PATHS="pyproject.toml uv.lock README.md src scripts"

dry_run=0
allow_unclean=0
for arg in "$@"; do
  case "$arg" in
    --dry-run) dry_run=1 ;;
    --allow-unclean) allow_unclean=1 ;;
    -h | --help)
      sed -n '2,29p' "$0" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *)
      echo "Unknown argument: $arg" >&2
      exit 2
      ;;
  esac
done

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$here/../.." && pwd)"

# Print a command, then run it unless this is a dry run.
run() {
  printf '+'
  printf ' %q' "$@"
  printf '\n'
  if [ "$dry_run" -eq 0 ]; then
    "$@"
  fi
}

# Run a read-only probe. A dry run prints it and reports "absent", so the
# create branch is the one printed.
probe() {
  if [ "$dry_run" -eq 1 ]; then
    printf '+ (probe)'
    printf ' %q' "$@"
    printf '\n'
    return 1
  fi
  "$@" >/dev/null 2>&1
}

# --- Source checks --------------------------------------------------------

cd "$repo_root"
if [ "$allow_unclean" -eq 0 ]; then
  if [ "$dry_run" -eq 1 ]; then
    echo "+ git fetch --quiet origin main   (skipped in a dry run; comparing with the local origin/main)"
  else
    git fetch --quiet origin main
  fi
  if [ -n "$(git status --porcelain)" ]; then
    echo "The checkout at $repo_root has uncommitted changes. Deploy from a clean checkout" \
      "of origin/main, or pass --allow-unclean." >&2
    exit 1
  fi
  head_sha="$(git rev-parse HEAD)"
  main_sha="$(git rev-parse origin/main)"
  if [ "$head_sha" != "$main_sha" ]; then
    echo "HEAD is $head_sha, but origin/main is $main_sha. Check out origin/main," \
      "or pass --allow-unclean." >&2
    exit 1
  fi
fi

# --- Stage the build context ----------------------------------------------

stage="$(mktemp -d "${TMPDIR:-/tmp}/oda-mirror-build.XXXXXX")"
trap 'rm -rf "$stage"' EXIT

# shellcheck disable=SC2086 # SOURCE_PATHS is a fixed list of paths without spaces.
if [ "$allow_unclean" -eq 0 ]; then
  git archive --format=tar HEAD $SOURCE_PATHS | tar -x -C "$stage"
else
  cp -R $SOURCE_PATHS "$stage"/
fi
cp "$here/Dockerfile" "$stage/Dockerfile"
cp "$here/Dockerfile.dockerignore" "$stage/.dockerignore"
staged_count="$(find "$stage" -type f | wc -l | tr -d ' ')"
if [ "$staged_count" -lt 5 ]; then
  echo "Staged only $staged_count files in $stage; expected the package source." >&2
  exit 1
fi
if [ "$allow_unclean" -eq 0 ]; then
  echo "Staged $staged_count files from $(git rev-parse --short HEAD) in $stage."
else
  echo "Staged $staged_count files from the working tree at $(git rev-parse --short HEAD) in $stage."
fi

G=(gcloud --project "$PROJECT" --quiet)

# --- APIs -----------------------------------------------------------------

run "${G[@]}" services enable \
  run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com \
  cloudscheduler.googleapis.com secretmanager.googleapis.com monitoring.googleapis.com

# --- Service accounts and secrets -----------------------------------------

ensure_service_account() {
  local name="$1" display="$2"
  if ! probe "${G[@]}" iam service-accounts describe "$name@$PROJECT.iam.gserviceaccount.com"; then
    run "${G[@]}" iam service-accounts create "$name" --display-name "$display"
    # A new account can be refused in IAM bindings for a short time after it is created.
    if [ "$dry_run" -eq 0 ]; then
      sleep 30
    fi
  fi
}

ensure_service_account "$RUNNER_SA_NAME" "OECD bulk mirror refresher (Cloud Run job $JOB)"
for secret in "$SECRET_ACCESS_KEY_ID" "$SECRET_SECRET_ACCESS_KEY"; do
  # The job reads version "latest", so it must exist and be enabled. This cannot
  # tell an empty value from a real one without reading the secret.
  if [ "$dry_run" -eq 1 ]; then
    probe "${G[@]}" secrets versions describe latest --secret "$secret" --format 'value(state)' || true
  else
    state="$("${G[@]}" secrets versions describe latest --secret "$secret" --format 'value(state)' || true)"
    if [ "$state" != "ENABLED" ]; then
      echo "The latest version of secret $secret is '${state:-missing}', not ENABLED." \
        "Add a version from a separate Terminal (see mirror/README.md) and rerun." >&2
      exit 1
    fi
  fi
  run "${G[@]}" secrets add-iam-policy-binding "$secret" \
    --member "serviceAccount:$RUNNER_SA" --role roles/secretmanager.secretAccessor \
    --condition None
done

# --- Image ----------------------------------------------------------------

# Cloud Build runs as its own account because this project refuses the default
# compute service account read access to the uploaded build source.
ensure_service_account "$BUILDER_SA_NAME" "Cloud Build for Cloud Run job $JOB"
if ! probe "${G[@]}" artifacts repositories describe "$IMAGE_REPO" --location "$REGION"; then
  run "${G[@]}" artifacts repositories create "$IMAGE_REPO" --location "$REGION" \
    --repository-format docker
fi
run "${G[@]}" projects add-iam-policy-binding "$PROJECT" \
  --member "serviceAccount:$BUILDER_SA" --role roles/logging.logWriter \
  --condition None --format none
run "${G[@]}" artifacts repositories add-iam-policy-binding "$IMAGE_REPO" \
  --location "$REGION" --member "serviceAccount:$BUILDER_SA" \
  --role roles/artifactregistry.writer --format none
run gcloud storage buckets add-iam-policy-binding "$BUILD_BUCKET" \
  --member "serviceAccount:$BUILDER_SA" --role roles/storage.objectViewer --format none

if [ "$allow_unclean" -eq 0 ]; then
  image_tag="$(git rev-parse HEAD)"
else
  image_tag="unclean-$(git rev-parse --short HEAD)-$(date -u +%Y%m%dT%H%M%SZ)"
fi
IMAGE="$REGION-docker.pkg.dev/$PROJECT/$IMAGE_REPO/$JOB:$image_tag"
run "${G[@]}" builds submit "$stage" \
  --region "$REGION" \
  --config "$here/cloudbuild.yaml" \
  --substitutions "_IMAGE=$IMAGE" \
  --service-account "projects/$PROJECT/serviceAccounts/$BUILDER_SA" \
  --gcs-source-staging-dir "$BUILD_BUCKET/source"

# --- Cloud Run job --------------------------------------------------------

# Cloud Run keeps temporary files in memory, and the CRS file is 1.18 GB.
# --max-retries 0 so a challenged run shows as one failed execution.
run "${G[@]}" run jobs deploy "$JOB" \
  --region "$REGION" \
  --image "$IMAGE" \
  --service-account "$RUNNER_SA" \
  --memory 4Gi \
  --cpu 2 \
  --tasks 1 \
  --max-retries 0 \
  --task-timeout 3600s \
  --set-env-vars "R2_ACCOUNT_ID=$R2_ACCOUNT_ID" \
  --set-secrets "R2_ACCESS_KEY_ID=$SECRET_ACCESS_KEY_ID:latest,R2_SECRET_ACCESS_KEY=$SECRET_SECRET_ACCESS_KEY:latest"

# --- Scheduler ------------------------------------------------------------

ensure_service_account "$SCHEDULER_SA_NAME" "Cloud Scheduler trigger for Cloud Run job $JOB"
run "${G[@]}" run jobs add-iam-policy-binding "$JOB" \
  --region "$REGION" --member "serviceAccount:$SCHEDULER_SA" --role roles/run.invoker

scheduler_flags=(
  --location "$REGION"
  --schedule "$SCHEDULE"
  --time-zone UTC
  --uri "$RUN_URI"
  --http-method POST
  --oauth-service-account-email "$SCHEDULER_SA"
  --oauth-token-scope https://www.googleapis.com/auth/cloud-platform
)
if probe "${G[@]}" scheduler jobs describe "$SCHEDULER_JOB" --location "$REGION"; then
  run "${G[@]}" scheduler jobs update http "$SCHEDULER_JOB" "${scheduler_flags[@]}"
else
  run "${G[@]}" scheduler jobs create http "$SCHEDULER_JOB" "${scheduler_flags[@]}"
fi

# --- Log-based metric -----------------------------------------------------

# Counts publishes, so a --dry-run or --prune execution that exits 0 does not
# reset the "Job not succeeding" alert.
metric_flags=(
  --description "Manifest publishes by $JOB with every dataset refreshed"
  --log-filter "resource.type=\"cloud_run_job\" AND resource.labels.job_name=\"$JOB\" AND jsonPayload.event=\"$PUBLISHED_METRIC\""
)
if probe "${G[@]}" logging metrics describe "$PUBLISHED_METRIC"; then
  run "${G[@]}" logging metrics update "$PUBLISHED_METRIC" "${metric_flags[@]}"
else
  run "${G[@]}" logging metrics create "$PUBLISHED_METRIC" "${metric_flags[@]}"
fi

# --- Alert policies -------------------------------------------------------

policy_count=0
for policy_file in "$here"/policy-*.json; do
  [ -f "$policy_file" ] || continue
  display_name="$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["displayName"])' "$policy_file")"
  filter="displayName=\"$display_name\""
  if [ "$dry_run" -eq 1 ]; then
    probe "${G[@]}" monitoring policies list --filter "$filter" --format 'value(name)' || true
    existing=""
  else
    existing="$("${G[@]}" monitoring policies list --filter "$filter" --format 'value(name)')"
  fi
  matches="$(printf '%s' "$existing" | grep -c . || true)"
  if [ "$matches" -gt 1 ]; then
    echo "$matches alert policies are named '$display_name'; delete the extras and rerun." >&2
    exit 1
  elif [ "$matches" -eq 1 ]; then
    run "${G[@]}" monitoring policies update "$existing" --policy-from-file "$policy_file"
  else
    run "${G[@]}" monitoring policies create --policy-from-file "$policy_file"
  fi
  policy_count=$((policy_count + 1))
done
if [ "$policy_count" -eq 0 ]; then
  echo "Found no policy-*.json in $here." >&2
  exit 1
fi
if [ "$dry_run" -eq 1 ]; then
  echo "Printed the commands for $policy_count alert policies."
else
  echo "Applied $policy_count alert policies."
fi

# --- First execution ------------------------------------------------------

run "${G[@]}" run jobs execute "$JOB" --region "$REGION" --async
if [ "$dry_run" -eq 1 ]; then
  echo "Dry run: ran no gcloud command."
else
  echo "Started an execution of $JOB. Follow it with:"
  echo "  gcloud run jobs executions list --job $JOB --region $REGION --project $PROJECT --limit 1"
fi
