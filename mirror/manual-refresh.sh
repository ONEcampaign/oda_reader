#!/bin/bash
# Refresh the OECD bulk mirror from this machine when the Cloud Run job cannot.
#
# Run it from the repository root of a clone of main. It needs gcloud, logged in with
# `gcloud auth login` as an account in the manual refresh group, and uv. It needs no
# Cloudflare or R2 credentials.
#
# Two steps:
#   1. On this machine, the refresher's --stage mode reads the mirror's manifest, asks
#      OECD's SDMX API for each dataset's current release, and for each dataset the
#      mirror is not confirmed for downloads OECD's file (or, when the mirror already
#      holds that file, a small confirmation), checks it, and uploads it to the staging
#      bucket gs://prod-fin-observatory-oda-mirror-staging with your gcloud login.
#   2. It runs the Cloud Run job oda-mirror-ingest and waits. The job runs the
#      refresher's --ingest-staged mode, checks what was staged, and publishes it to the
#      mirror.
# When every dataset is already current, it says so and stops after step 1. When OECD
# has published a release but its file server still serves the old file, step 1 stages
# a confirmation, which the job records without confirming the release. A new file
# dated more than a day before the release is published without confirming it either.
# If nothing else was staged, the script runs the job and then says to try again in a
# few hours.
#
# Arguments go to step 1, for example --dataset dac1. Safe to run again.
# Refuses to run unless the checkout is on main, since the refresher imports this
# checkout's oda_reader; set ODA_MIRROR_ALLOW_BRANCH=1 to run from another branch.
#
# Exit codes: 0 when the job ran and everything staged was published or recorded, or
# when nothing needed refreshing; 1 otherwise.
set -euo pipefail

PROJECT="prod-fin-observatory"
REGION="europe-west1"
# Must match INGEST_JOB in mirror/cloudrun/deploy.sh. The group may run it only as
# deployed, so this script passes it no arguments.
JOB="oda-mirror-ingest"
# Must match EXIT_NOTHING_TO_STAGE, EXIT_PARTLY_STAGED and EXIT_WAITING in
# scripts/mirror/refresh_oecd_mirror.py.
EXIT_NOTHING_TO_STAGE=3
EXIT_PARTLY_STAGED=4
EXIT_WAITING=5

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

for tool in gcloud uv; do
  if ! command -v "$tool" >/dev/null; then
    echo "$tool is not on PATH. See mirror/README.md, section \"Manual refresh\"." >&2
    exit 1
  fi
done

account="$(gcloud auth list --filter=status:ACTIVE --format='value(account)' 2>/dev/null || true)"
if [ -z "$account" ]; then
  echo "gcloud has no active account. Run \`gcloud auth login\` and try again." >&2
  exit 1
fi

branch="$(git symbolic-ref --quiet --short HEAD || true)"
if [ "$branch" != "main" ] && [ "${ODA_MIRROR_ALLOW_BRANCH:-}" != "1" ]; then
  echo "The checkout at $repo_root is on '${branch:-a detached HEAD}', not main." \
    "Run \`git switch main && git pull\`, or set ODA_MIRROR_ALLOW_BRANCH=1." >&2
  exit 1
fi

echo "Refreshing the OECD bulk mirror as $account."
echo "1. Download from OECD what the mirror lacks and stage it in Cloud Storage."
echo "2. Run the Cloud Run job $JOB in $PROJECT to publish it, and wait."
echo

status=0
uv run --group mirror python -m scripts.mirror.refresh_oecd_mirror --stage "$@" || status=$?
case "$status" in
  0) ;;
  "$EXIT_NOTHING_TO_STAGE")
    echo
    echo "The mirror already holds OECD's current release of every dataset. Nothing to do."
    exit 0
    ;;
  "$EXIT_PARTLY_STAGED")
    echo
    echo "Some datasets could not be staged; the log above says why. Publishing the rest."
    ;;
  "$EXIT_WAITING") ;;
  *)
    echo
    echo "Nothing was staged; the log above says why. The job was not started." >&2
    exit 1
    ;;
esac

echo
echo "Running $JOB. This takes a few minutes."
if ! gcloud run jobs execute "$JOB" --region "$REGION" --project "$PROJECT" --wait; then
  echo >&2
  echo "The job did not succeed. PERMISSION_DENIED above means $account is not in the" \
    "manual refresh group; ask a maintainer to add it. Otherwise, a maintainer can read" \
    "the job's log with:" >&2
  echo "  gcloud run jobs executions list --job $JOB --region $REGION --project $PROJECT --limit 1" >&2
  echo "  gcloud logging read 'resource.type=\"cloud_run_job\" AND resource.labels.job_name=\"$JOB\"'" \
    "--project $PROJECT --limit 200 --freshness 1h --format 'value(textPayload)'" >&2
  exit 1
fi

echo
echo "The mirror's manifest now says:"
uv run --group mirror python -m scripts.mirror.refresh_oecd_mirror --status "$@" || true

if [ "$status" -eq "$EXIT_WAITING" ]; then
  echo
  echo "OECD has not published the new files yet; try again in a few hours."
fi
if [ "$status" -eq "$EXIT_PARTLY_STAGED" ]; then
  exit 1
fi
