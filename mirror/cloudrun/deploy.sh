#!/bin/bash
# Deploy the OECD bulk mirror refresher to Cloud Run in prod-fin-observatory.
#
# Creates or updates, in order:
#   - the APIs the job needs;
#   - service account oda-mirror-refresher, with secretAccessor on the two R2 secrets;
#   - staging bucket gs://prod-fin-observatory-oda-mirror-staging for manual refreshes
#     (mirror/manual-refresh.sh), with uniform access, no public access, objects deleted
#     after 7 days (staging-lifecycle.json), and objectUser for oda-mirror-refresher;
#   - service account oda-mirror-builder, which Cloud Build runs as, with log writing, push
#     to Artifact Registry repository cloud-run-source-deploy, and read on the source bucket;
#   - the refresher image, built by Cloud Build from mirror/cloudrun/Dockerfile and tagged
#     with the commit;
#   - Cloud Run job oda-mirror-refresh, running that image;
#   - Cloud Run job oda-mirror-ingest, running that image with its arguments fixed to
#     --ingest-staged, as the same service account with the same secrets;
#   - for the Google group in MANUAL_REFRESH_GROUP: create and read objects on the staging
#     bucket, and run oda-mirror-ingest without overrides and wait for it; skipped with a
#     warning while MANUAL_REFRESH_GROUP is empty;
#   - service account oda-mirror-scheduler, with run.invoker on the job;
#   - Cloud Scheduler job oda-mirror-refresh-daily, which runs the job hourly, on the hour;
#   - log-based counter metric oda_mirror_current, counting the JSON line either job
#     prints when it publishes the manifest with every dataset holding OECD's current
#     release;
#   - the alert policy in policy-not-succeeding.json, matched to an existing policy by
#     displayName, sent to the existing Slack notification channel
#     OPS_ALERT_SLACK_CHANNEL, which posts to #one-data-platform-alerts;
#   - the alert policy in policy-manual-refresh-needed.json, sent to the existing Slack
#     notification channel MANUAL_REFRESH_SLACK_CHANNEL, which posts to
#     #data-team-engineering when the job cannot download a new OECD release.
#     Both channels are matched by display name. The script cannot create a Slack
#     channel (that needs OAuth in the console), so it stops with instructions when one
#     is missing;
#   - one execution of the job, without waiting for it.
# Running it again updates each resource in place.
#
# The "mirror not confirmed current" policy fires when that metric has had no points in
# 24 hours for an hour running, which is true of a job that has never run, so the script
# starts one at the end.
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
# Runs only --ingest-staged, for mirror/manual-refresh.sh. Must match INGEST_JOB there
# and the job names in policy-not-succeeding.json.
INGEST_JOB="oda-mirror-ingest"
# The name predates the hourly schedule; it stays, since commands and alerts name it.
SCHEDULER_JOB="oda-mirror-refresh-daily"
# Hourly, so the job picks up a release within the hour. A run with every dataset
# current reads six content constraints and sends nothing to OECD's file server.
SCHEDULE="0 * * * *"
RUNNER_SA_NAME="oda-mirror-refresher"
SCHEDULER_SA_NAME="oda-mirror-scheduler"
BUILDER_SA_NAME="oda-mirror-builder"
IMAGE_REPO="cloud-run-source-deploy"
SECRET_ACCESS_KEY_ID="oda-mirror-r2-access-key-id"
SECRET_SECRET_ACCESS_KEY="oda-mirror-r2-secret-access-key"
R2_ACCOUNT_ID="8b994c58b2ba94f032bbe3bc3fd97d52"
# Must match CURRENT_EVENT in scripts/mirror/refresh_oecd_mirror.py and the
# metric name in policy-not-succeeding.json.
CURRENT_METRIC="oda_mirror_current"
# Must match DEFAULT_STAGING_BUCKET in scripts/mirror/refresh_oecd_mirror.py, which
# mirror/manual-refresh.sh stages in. The job reads it from ODA_MIRROR_STAGING_BUCKET.
STAGING_BUCKET_NAME="$PROJECT-oda-mirror-staging"
# The Google group whose members may run mirror/manual-refresh.sh, as group@domain.
# It only receives the IAM grants. While empty, the script grants the group nothing and
# prints a warning.
MANUAL_REFRESH_GROUP="dfo-mirror-refreshers@one.org"
# Display name of the Slack notification channel for #data-team-engineering, which the
# "manual refresh needed" alert posts to. It must already exist in the project.
MANUAL_REFRESH_SLACK_CHANNEL="oda-mirror #data-team-engineering"
# Display name of the Slack notification channel for the private channel
# #one-data-platform-alerts, which the "mirror not confirmed current" alert posts to. It
# must already exist in the project.
OPS_ALERT_SLACK_CHANNEL="one-data-platform-alerts"

RUNNER_SA="$RUNNER_SA_NAME@$PROJECT.iam.gserviceaccount.com"
SCHEDULER_SA="$SCHEDULER_SA_NAME@$PROJECT.iam.gserviceaccount.com"
BUILDER_SA="$BUILDER_SA_NAME@$PROJECT.iam.gserviceaccount.com"
BUILD_BUCKET="gs://${PROJECT}_cloudbuild"
STAGING_BUCKET="gs://$STAGING_BUCKET_NAME"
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
      sed -n '2,43p' "$0" | sed 's/^# \{0,1\}//'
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
  cloudscheduler.googleapis.com secretmanager.googleapis.com monitoring.googleapis.com \
  storage.googleapis.com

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

# --- Staging bucket -------------------------------------------------------

# mirror/manual-refresh.sh stages OECD's files here, and the job's --ingest-staged
# mode publishes them to R2 and deletes them. The lifecycle rule removes anything
# left behind after 7 days.
if ! probe "${G[@]}" storage buckets describe "$STAGING_BUCKET"; then
  run "${G[@]}" storage buckets create "$STAGING_BUCKET" --location "$REGION" \
    --uniform-bucket-level-access --public-access-prevention
fi
run "${G[@]}" storage buckets update "$STAGING_BUCKET" \
  --lifecycle-file "$here/staging-lifecycle.json"
# The ingest lists, reads and deletes staged objects. objectUser is the narrowest
# predefined role with storage.objects.delete besides objectAdmin, which adds IAM
# control over objects.
run "${G[@]}" storage buckets add-iam-policy-binding "$STAGING_BUCKET" \
  --member "serviceAccount:$RUNNER_SA" --role roles/storage.objectUser --format none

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

# --- Cloud Run jobs -------------------------------------------------------

# Both jobs run the same image as the same account with the same secrets.
# Cloud Run keeps temporary files in memory, and the CRS file is 1.18 GB, which an
# ingest may copy too. --max-retries 0 so a challenged or rejected run shows as one
# failed execution.
job_flags=(
  --region "$REGION"
  --image "$IMAGE"
  --service-account "$RUNNER_SA"
  --memory 4Gi
  --cpu 2
  --tasks 1
  --max-retries 0
  --task-timeout 3600s
  --set-env-vars "R2_ACCOUNT_ID=$R2_ACCOUNT_ID,ODA_MIRROR_STAGING_BUCKET=$STAGING_BUCKET_NAME"
  --set-secrets "R2_ACCESS_KEY_ID=$SECRET_ACCESS_KEY_ID:latest,R2_SECRET_ACCESS_KEY=$SECRET_SECRET_ACCESS_KEY:latest"
)
run "${G[@]}" run jobs deploy "$JOB" "${job_flags[@]}"
# The group may run this job only as deployed, so its arguments are set here.
run "${G[@]}" run jobs deploy "$INGEST_JOB" "${job_flags[@]}" --args=--ingest-staged

# --- Manual refresh group -------------------------------------------------

# Bound on the bucket and the ingest job, never the project or oda-mirror-refresh.
# Bucket: objectCreator (storage.objects.create) stages files, and objectViewer
# (storage.objects.get, storage.objects.list) lets `gcloud storage cp --no-clobber` look
# up an object before it uploads, so a second run skips what the first staged.
# objectCreator alone cannot overwrite or delete.
# Job: jobsExecutor (run.jobs.run, run.executions.cancel) runs oda-mirror-ingest as
# deployed. It lacks run.jobs.runWithOverrides, so the group cannot change the job's
# arguments or environment, for example to point R2_ACCOUNT_ID at another host with
# the R2 credentials. viewer adds run.jobs.get, run.executions.get and
# run.operations.get, which `--wait` polls; it is the narrowest predefined Cloud Run
# role with run.executions.get.
if [ -z "$MANUAL_REFRESH_GROUP" ]; then
  echo "WARNING: MANUAL_REFRESH_GROUP is empty, so no one can run mirror/manual-refresh.sh" \
    "except accounts that already hold these roles. Set it in $0 and rerun." >&2
else
  for role in roles/storage.objectCreator roles/storage.objectViewer; do
    run "${G[@]}" storage buckets add-iam-policy-binding "$STAGING_BUCKET" \
      --member "group:$MANUAL_REFRESH_GROUP" --role "$role" --format none
  done
  for role in roles/run.jobsExecutor roles/run.viewer; do
    run "${G[@]}" run jobs add-iam-policy-binding "$INGEST_JOB" \
      --region "$REGION" --member "group:$MANUAL_REFRESH_GROUP" --role "$role" --format none
  done
fi

# --- Scheduler ------------------------------------------------------------

ensure_service_account "$SCHEDULER_SA_NAME" "Cloud Scheduler trigger for Cloud Run job $JOB"
run "${G[@]}" run jobs add-iam-policy-binding "$JOB" \
  --region "$REGION" --member "serviceAccount:$SCHEDULER_SA" --role roles/run.invoker

scheduler_flags=(
  --location "$REGION"
  --schedule "$SCHEDULE"
  --description "Runs Cloud Run job $JOB hourly, on the hour"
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

# Counts runs of either job that found every dataset current, so a --dry-run or
# --prune execution that exits 0 does not close the "mirror not confirmed current"
# alert, and a manual refresh does.
metric_flags=(
  --description "Runs of $JOB or $INGEST_JOB that confirmed the mirror holds OECD's current release of every dataset"
  --log-filter "resource.type=\"cloud_run_job\" AND (resource.labels.job_name=\"$JOB\" OR resource.labels.job_name=\"$INGEST_JOB\") AND jsonPayload.event=\"$CURRENT_METRIC\""
)
if probe "${G[@]}" logging metrics describe "$CURRENT_METRIC"; then
  run "${G[@]}" logging metrics update "$CURRENT_METRIC" "${metric_flags[@]}"
else
  run "${G[@]}" logging metrics create "$CURRENT_METRIC" "${metric_flags[@]}"
fi

# --- Alert policies -------------------------------------------------------

# Create or update the policy in $2, matched by the displayName in $1.
ensure_policy() {
  local source_file="$1" policy_file="$2" display_name filter existing matches
  display_name="$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["displayName"])' "$source_file")"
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
}

# Set channel_id to the id of the Slack notification channel with display name $1, which
# posts to the Slack channel $2. Stops with console instructions when none or several match.
find_slack_channel() {
  local name="$1" room="$2" filter matches
  filter="displayName=\"$name\" AND type=\"slack\""
  if [ "$dry_run" -eq 1 ]; then
    probe "${G[@]}" beta monitoring channels list --filter "$filter" --format 'value(name)' || true
    channel_id=""
  else
    channel_id="$("${G[@]}" beta monitoring channels list --filter "$filter" --format 'value(name)')"
  fi
  matches="$(printf '%s' "$channel_id" | grep -c . || true)"
  if [ "$matches" -gt 1 ]; then
    echo "$matches notification channels are named '$name'; delete the extras and rerun." >&2
    exit 1
  elif [ "$matches" -eq 0 ] && [ "$dry_run" -eq 0 ]; then
    echo "No Slack notification channel is named '$name' in $PROJECT." \
      "Slack channels can only be created in the console: open Monitoring > Alerting >" \
      "Edit notification channels > Slack > Add new, authorise the workspace, invite" \
      "\"Google Cloud Monitoring\" to $room, use that display name, and rerun." >&2
    exit 1
  fi
  if [ "$dry_run" -eq 1 ]; then
    # Only the lookup is probed; the channel's id is a placeholder.
    channel_id="projects/$PROJECT/notificationChannels/CHANNEL_ID"
  fi
}

# Create or update the policy in file $1, sent to the notification channel $2. The policy
# file lists no channel; the copy deployed names this one.
ensure_policy_with_channel() {
  local source_file="$1" channel="$2" deployed
  deployed="$stage/$(basename "$source_file")"
  python3 - "$source_file" "$deployed" "$channel" <<'PY'
import json
import sys

source, target, channel = sys.argv[1:]
with open(source) as f:
    policy = json.load(f)
policy["notificationChannels"] = [channel]
with open(target, "w") as f:
    json.dump(policy, f, indent=2)
PY
  echo "  ($(basename "$source_file"), sent to $channel)"
  ensure_policy "$source_file" "$deployed"
}

# Posts to #one-data-platform-alerts, so a colleague checks the mirror.
find_slack_channel "$OPS_ALERT_SLACK_CHANNEL" "#one-data-platform-alerts"
ensure_policy_with_channel "$here/policy-not-succeeding.json" "$channel_id"

# Posts to #data-team-engineering, so a colleague runs mirror/manual-refresh.sh.
find_slack_channel "$MANUAL_REFRESH_SLACK_CHANNEL" "#data-team-engineering"
ensure_policy_with_channel "$here/policy-manual-refresh-needed.json" "$channel_id"

# --- First execution ------------------------------------------------------

run "${G[@]}" run jobs execute "$JOB" --region "$REGION" --async
if [ "$dry_run" -eq 1 ]; then
  echo "Dry run: ran no gcloud command."
else
  echo "Started an execution of $JOB. Follow it with:"
  echo "  gcloud run jobs executions list --job $JOB --region $REGION --project $PROJECT --limit 1"
fi
