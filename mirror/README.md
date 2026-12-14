# Bulk-file mirror

The mirror serves byte-identical copies of OECD's bulk files at `https://bulk.developmentfinance.org/oecd/`. `oda_reader` reads it when OECD's file server challenges a download. This directory holds the three parts a maintainer runs:

- `scripts/mirror/refresh_oecd_mirror.py` copies OECD's files into the R2 bucket `developmentfinance-bulk` and writes `oecd/manifest.json`. `cloudrun/` runs it daily as a Cloud Run job in `prod-fin-observatory`, and `refresher/` runs it on a maintainer's Mac as the fallback. OECD's file server has challenged Cloud Run before, so the laptop job stays installed.
- `worker/` is the Cloudflare Worker that serves the bucket on the custom domain and rate limits each client IP.

## R2 credentials

Create an R2 API token in the ONE Campaign Cloudflare account with the permission Object Read & Write, limited to the bucket `developmentfinance-bulk`. Store its two values in the macOS Keychain. Each command prompts for the value:

```bash
security add-generic-password -s oda-mirror-r2 -a access-key-id -w
security add-generic-password -s oda-mirror-r2 -a secret-access-key -w
```

`refresher/run-refresh.sh` reads these two items. The account id `8b994c58b2ba94f032bbe3bc3fd97d52` is set in that script.

The Cloud Run job reads the same two values from the Secret Manager secrets `oda-mirror-r2-access-key-id` and `oda-mirror-r2-secret-access-key` in `prod-fin-observatory`. R2's S3 secret access key is the SHA-256 hex digest of the API token's value, so `oda-mirror-r2-secret-access-key` holds that digest, the same string as the Keychain item `secret-access-key`. After rotating the token, update both copies. Run these commands in a separate Terminal window, outside Claude Code. A `!` command there gets no standard input, so `--data-file=-` would store an empty secret.

```bash
security find-generic-password -s oda-mirror-r2 -a access-key-id -w | tr -d '\n' \
  | gcloud secrets versions add oda-mirror-r2-access-key-id --project prod-fin-observatory --data-file=-
security find-generic-password -s oda-mirror-r2 -a secret-access-key -w | tr -d '\n' \
  | gcloud secrets versions add oda-mirror-r2-secret-access-key --project prod-fin-observatory --data-file=-
```

## Cloud Run job

The Cloud Run job `oda-mirror-refresh` in `prod-fin-observatory` (europe-west1) runs the refresher once a day. The Cloud Scheduler job `oda-mirror-refresh-daily` starts it at 05:30 UTC through the Cloud Run Admin API, as the service account `oda-mirror-scheduler`. The job runs as `oda-mirror-refresher`, which can read only the two R2 secrets. It has 2 CPUs and 4 GiB of memory, because Cloud Run keeps temporary files in memory and the CRS file is 1.18 GB. It stops after an hour and does not retry, so a run that OECD challenges shows as one failed execution.

### Deploy

`cloudrun/deploy.sh` creates or updates every resource: the APIs, the three service accounts and their roles, the job, the scheduler job, the log-based metric `oda_mirror_manifest_published`, and the two alert policies. It builds the image with Cloud Build from `cloudrun/Dockerfile`, running as the service account `oda-mirror-builder`, pushes it to the Artifact Registry repository `cloud-run-source-deploy` tagged with the commit, and deploys the job from that image, so it needs no local Docker. Run it from a clean checkout of `origin/main`, after each release that changes `oda_reader` or the refresher:

```bash
git fetch origin && git checkout --detach origin/main
mirror/cloudrun/deploy.sh --dry-run   # print every gcloud command
mirror/cloudrun/deploy.sh
```

The script ends by starting one execution of the job without waiting for it. The `Job not succeeding` alert fires when no execution has published the manifest with every dataset refreshed in 36 hours, which holds for a job that has never run, so without that first run the alert would fire 12 hours after the first deploy. Check that the execution succeeded with `gcloud run jobs executions list --job oda-mirror-refresh --region europe-west1 --project prod-fin-observatory --limit 1`.

The script refuses a checkout with uncommitted changes or a `HEAD` other than `origin/main`. `--allow-unclean` builds from the working tree as it is. The deploying account needs to manage Cloud Run, Cloud Scheduler, IAM service accounts, Secret Manager policies, log-based metrics, and Monitoring alert policies in the project.

To build and try the image locally from the repository root:

```bash
docker build -f mirror/cloudrun/Dockerfile -t oda-mirror-refresh .
docker run --rm oda-mirror-refresh --help
```

### Run it by hand

```bash
gcloud run jobs execute oda-mirror-refresh --region europe-west1 --project prod-fin-observatory --wait
gcloud run jobs execute oda-mirror-refresh --region europe-west1 --project prod-fin-observatory --args=--dry-run
```

Arguments after `--args` go to the refresher, comma-separated, for example `--args=--dataset,dac1` or `--args=--prune`.

### Alerts

Two alert policies email `dfo-alerts@one.org`. Their text, in `cloudrun/policy-*.json`, carries the steps below.

- `oda-mirror-refresh Job execution failed` fires when an execution exits non-zero, usually because OECD challenged one or more files or a run found another run's lease. It closes after an hour.
- `oda-mirror-refresh Job not succeeding` fires when no execution has published the manifest with every dataset refreshed for 36 hours, which covers a failed run that nobody fixed and a scheduler that stopped starting the job. Cloud Monitoring allows PromQL alerts on log-based metrics a lookback of at most 25 hours, so the policy counts publishes over 24 hours and fires once that count has stayed at zero for 12 hours. Such a publish prints one JSON line with `"event": "oda_mirror_manifest_published"`, and the log-based metric of the same name counts those lines. An execution with `--dry-run` or `--prune` publishes nothing and leaves the alert open. A run limited with `--dataset` that refreshes every dataset it names counts as a publish. Cloud Monitoring closes the incident once the condition stops holding: the policy is evaluated hourly, so it closes about two hours after the next publish. The policy sets no `autoClose`, because Cloud Monitoring does not apply one to PromQL conditions.

To respond:

1. Check whether the mirror is already current, since the 09:30 laptop run may have refreshed it. A laptop success does not close a Cloud Run alert. The next Cloud Run execution that publishes does, about two hours later.

   ```bash
   curl -s https://bulk.developmentfinance.org/oecd/manifest.json | jq '.generated_at, [.files[] | .checked_at]'
   ```

1. Find the failed execution and read its log:

   ```bash
   gcloud run jobs executions list --job oda-mirror-refresh --region europe-west1 --project prod-fin-observatory --limit 5
   gcloud run jobs executions describe EXECUTION --region europe-west1 --project prod-fin-observatory
   ```

   In Logs Explorer, filter on `resource.type="cloud_run_job"`, `resource.labels.job_name="oda-mirror-refresh"`, and `labels."run.googleapis.com/execution_name"="EXECUTION"`. A failed dataset logs `<dataset>: refresh failed; its entry is unchanged.` with a traceback. A traceback ending in `refused the version request` means OECD's file server sent a Cloudflare challenge, a 403 or a 429.

1. Run the job again with `gcloud run jobs execute oda-mirror-refresh --region europe-west1 --project prod-fin-observatory --wait`. Anyone with access to the project can do this.

1. Only if the logs show a Cloudflare challenge, run `mirror/refresher/run-refresh.sh` from a clone of `main` on a Mac that holds the Keychain items, and check `~/Library/Logs/oda-mirror-refresh.log` for exit code 0.

A run that stops with `Another refresh holds locks/oecd-refresh.json` found another run's lease, which may belong to a prune. The message names the holder and the expiry time. Either that run is still going, or it was killed before it released the lease, for example by the job's one-hour timeout. Wait for the running one to finish, or retry after the expiry time. The section below says how to clear a lease by hand.

## Run the refresher by hand

From the repository root:

```bash
export R2_ACCOUNT_ID=8b994c58b2ba94f032bbe3bc3fd97d52
export R2_ACCESS_KEY_ID=$(security find-generic-password -s oda-mirror-r2 -a access-key-id -w)
export R2_SECRET_ACCESS_KEY=$(security find-generic-password -s oda-mirror-r2 -a secret-access-key -w)
uv run --group mirror python -m scripts.mirror.refresh_oecd_mirror [--dry-run] [--dataset NAME]
```

`--dry-run` prints what would change and writes nothing. `--dataset` limits the run to one dataset and can repeat. The names are `crs`, `crs-reduced`, `dac1`, `dac2a`, `dac2b`, and `multisystem`. `R2_BUCKET` overrides the bucket name.

A run probes each file's version token and downloads only files whose token changed or whose object is missing from the bucket or differs from the recorded size. It refuses a download that is not a whole zip or parquet file. It exits 1 if any dataset failed, after refreshing the others. A failed dataset keeps its previous manifest entry.

A refresh deletes nothing. Objects it replaced stay in the bucket until a prune removes them, described in the next section.

One run at a time, refresh or prune, holds the lease `locks/oecd-refresh.json` in the bucket, which records the run's owner id, host, start time, and expiry 90 minutes later. That is longer than the job's one-hour timeout, and short enough that a lease left by a killed 05:30 UTC run has expired before the 09:30 laptop run, summer or winter. A second run that finds a live lease exits 1 with the holder and expiry in its message and writes nothing. A run publishes the manifest only if no other process changed it since the run read it and the lease is still the run's own, and otherwise exits 1 without publishing or deleting anything. A refresh that names an object the bucket already holds copies the object onto itself, so its write time is new and a prune keeps it. A run that crashes leaves its lease live until it expires. If you are sure no refresh is running, clear it from `mirror/worker` with `npx wrangler r2 object delete developmentfinance-bulk/locks/oecd-refresh.json --remote`.

To run the same wrapper the daily job uses, which reads the Keychain and writes the log:

```bash
mirror/refresher/run-refresh.sh [--dry-run]
```

## Prune old objects

Nothing deletes objects on a schedule. Each replaced file leaves its old object behind, so the bucket grows by the size of every file OECD republishes. Prune by hand when the bucket's size matters, for example once a quarter, with the same environment as above:

```bash
uv run --group mirror python -m scripts.mirror.refresh_oecd_mirror --prune --dry-run
uv run --group mirror python -m scripts.mirror.refresh_oecd_mirror --prune
```

The dry run lists the keys a prune would delete and writes nothing. A prune takes the lease, reads the live manifest and its ETag, and deletes each dataset's objects that the manifest does not name and that were written more than seven days ago. Before each delete it checks that the manifest still has the ETag it read and that the lease is still its own. At the first change it stops and exits 1, deleting nothing more, so it never removes an object a newly published manifest names. Run it again once the other run has finished. `--dataset` limits a prune as it limits a refresh. With no manifest in the bucket, a prune deletes nothing.

From Cloud Run, run `gcloud run jobs execute oda-mirror-refresh --region europe-west1 --project prod-fin-observatory --args=--prune --wait`.

## Laptop fallback job

The launchd job `org.developmentfinance.oda-mirror-refresh` runs `refresher/run-refresh.sh` at 09:30 local time, after the Cloud Run job. When the Cloud Run run succeeded, the laptop run finds every token unchanged and only stamps `checked_at`. The lease keeps the two from writing at once. If the Mac is asleep then, launchd runs the job at the next wake. The script appends timestamped output to `~/Library/Logs/oda-mirror-refresh.log` and posts a macOS notification when the refresher exits non-zero. Anything the script itself fails to log, such as an error before it opens the log, goes to `~/Library/Logs/oda-mirror-refresh.launchd.log`.

The refresher imports the `oda_reader` in its checkout, so `run-refresh.sh` refuses to run unless that checkout is on `main`. Keep a dedicated clone of `main` for the job, and pull it after each release. Set `ODA_MIRROR_ALLOW_BRANCH=1` to run the wrapper from another branch by hand.

Install it from the root of that clone. The plist holds placeholders for the script path and your home directory, because launchd does not expand `~`, so the command below writes a copy with both filled in into `~/Library/LaunchAgents`:

```bash
sed -e "s|/ABSOLUTE/PATH/TO/oda-importer|$PWD|" -e "s|/ABSOLUTE/HOME|$HOME|" \
  mirror/refresher/org.developmentfinance.oda-mirror-refresh.plist \
  > ~/Library/LaunchAgents/org.developmentfinance.oda-mirror-refresh.plist
launchctl bootstrap "gui/$(id -u)" ~/Library/LaunchAgents/org.developmentfinance.oda-mirror-refresh.plist
```

Start a run at once with `launchctl kickstart "gui/$(id -u)/org.developmentfinance.oda-mirror-refresh"`. The first run may ask permission to read the Keychain items. Choose Always Allow. The plist holds the checkout's path, so reinstall after moving the checkout.

Uninstall it:

```bash
launchctl bootout "gui/$(id -u)/org.developmentfinance.oda-mirror-refresh"
rm ~/Library/LaunchAgents/org.developmentfinance.oda-mirror-refresh.plist
```

## Worker

The Worker serves `GET` and `HEAD` for keys under `oecd/`, reads the bucket through the `BUCKET` binding, and answers 404 for anything else. Deploy it from `mirror/worker` after `npx wrangler login` with an account that manages the zone `developmentfinance.org`:

```bash
cd mirror/worker
npm ci && npx wrangler deploy
./smoke.sh [BASE_URL]
```

`smoke.sh` needs `curl` and `jq`. It checks that the manifest is valid JSON, that the first listed object has the manifest's size, that an unknown path returns 404, and that `PUT` returns 405. It exits non-zero on any failure, and `BASE_URL` defaults to `https://bulk.developmentfinance.org`. Run it after the first refresh, because the bucket holds no manifest before then.

## Rate limits

The Worker allows 30 file requests and 120 other requests (the manifest and everything else) per minute per client IP. A client over the limit receives 429 with `Retry-After: 60`. Cloudflare counts each limit separately in each of its locations, so the figures are approximate. They are set in `worker/wrangler.jsonc`.

## Bucket layout

Objects are `oecd/<dataset>/<sha256><extension>`, immutable and cached for a year. The manifest, `oecd/manifest.json`, is cached for five minutes and written last in each run, so a reader never sees an entry whose object is missing. A refresh deletes nothing, and a prune keeps every object the live manifest names and any object written in the last seven days. The bucket is private, and only the Worker serves it publicly.
