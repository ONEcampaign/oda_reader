# Bulk-file mirror

The mirror serves byte-identical copies of OECD's bulk files at `https://bulk.developmentfinance.org/oecd/`. `oda_reader` reads it when OECD's file server challenges a download. This directory holds the parts a maintainer runs:

- `scripts/mirror/refresh_oecd_mirror.py` copies OECD's files into the R2 bucket `developmentfinance-bulk` and writes `oecd/manifest.json`. `cloudrun/` runs it hourly as a Cloud Run job in `prod-fin-observatory`.
- `manual-refresh.sh` refreshes the mirror from a colleague's machine when OECD's file server challenges the Cloud Run job, which it does on most files. The colleague needs a Google login, not R2 credentials.
- `worker/` is the Cloudflare Worker that serves the bucket on the custom domain and rate limits each client IP.

## R2 credentials

Create an R2 API token in the ONE Campaign Cloudflare account with the permission Object Read & Write, limited to the bucket `developmentfinance-bulk`. Store its two values in the macOS Keychain. Each command prompts for the value:

```bash
security add-generic-password -s oda-mirror-r2 -a access-key-id -w
security add-generic-password -s oda-mirror-r2 -a secret-access-key -w
```

A maintainer who runs the refresher directly reads these two items, as in [Run the refresher by hand](#run-the-refresher-by-hand). The account id is `8b994c58b2ba94f032bbe3bc3fd97d52`.

The Cloud Run job reads the same two values from the Secret Manager secrets `oda-mirror-r2-access-key-id` and `oda-mirror-r2-secret-access-key` in `prod-fin-observatory`. R2's S3 secret access key is the SHA-256 hex digest of the API token's value, so `oda-mirror-r2-secret-access-key` holds that digest, the same string as the Keychain item `secret-access-key`. After rotating the token, update both copies. Run these commands in a separate Terminal window, outside Claude Code. A `!` command there gets no standard input, so `--data-file=-` would store an empty secret.

```bash
security find-generic-password -s oda-mirror-r2 -a access-key-id -w | tr -d '\n' \
  | gcloud secrets versions add oda-mirror-r2-access-key-id --project prod-fin-observatory --data-file=-
security find-generic-password -s oda-mirror-r2 -a secret-access-key -w | tr -d '\n' \
  | gcloud secrets versions add oda-mirror-r2-secret-access-key --project prod-fin-observatory --data-file=-
```

## Cloud Run job

The Cloud Run job `oda-mirror-refresh` in `prod-fin-observatory` (europe-west1) runs the refresher every hour, so it picks up a new release within the hour. A run that finds every dataset current reads the datasets' content constraints from OECD's SDMX API and sends nothing to OECD's file server. The Cloud Scheduler job `oda-mirror-refresh-daily`, named before the schedule became hourly, starts it on the hour through the Cloud Run Admin API, as the service account `oda-mirror-scheduler`. The job runs as `oda-mirror-refresher`, which can read only the two R2 secrets and the staging bucket of [manual refreshes](#manual-refresh). It has 2 CPUs and 4 GiB of memory, because Cloud Run keeps temporary files in memory and the CRS file is 1.18 GB. It stops after an hour and does not retry, so a run that OECD challenges shows as one failed execution. A second job, `oda-mirror-ingest`, runs the same image as the same account with the same secrets and resources, with its arguments fixed to `--ingest-staged` when it is deployed. [Manual refreshes](#manual-refresh) run it.

### Deploy

`cloudrun/deploy.sh` creates or updates every resource: the APIs, the three service accounts and their roles, the staging bucket and the manual refresh group's roles, the two jobs, the scheduler job, the log-based metric `oda_mirror_current`, and the two alert policies, each sending to an existing Slack notification channel (`one-data-platform-alerts` and `oda-mirror #data-team-engineering`). It builds the image with Cloud Build from `cloudrun/Dockerfile`, running as the service account `oda-mirror-builder`, pushes it to the Artifact Registry repository `cloud-run-source-deploy` tagged with the commit, and deploys both jobs from that image, so it needs no local Docker. Run it from a clean checkout of `origin/main`, after each release that changes `oda_reader` or the refresher:

```bash
git fetch origin && git checkout --detach origin/main
mirror/cloudrun/deploy.sh --dry-run   # print every gcloud command
mirror/cloudrun/deploy.sh
```

The script ends by starting one execution of the job without waiting for it. The `mirror not confirmed current` alert fires when no execution has confirmed every dataset current for 25 hours, which holds for a job that has never run, so without that first run the alert would fire an hour after the first deploy. Check that the execution succeeded with `gcloud run jobs executions list --job oda-mirror-refresh --region europe-west1 --project prod-fin-observatory --limit 1`.

The script refuses a checkout with uncommitted changes or a `HEAD` other than `origin/main`. `--allow-unclean` builds from the working tree as it is. The deploying account needs to manage Cloud Run, Cloud Scheduler, Cloud Storage buckets, IAM service accounts, Secret Manager policies, log-based metrics, and Monitoring alert policies and notification channels in the project.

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

Two alert policies watch the mirror:

- `oda-mirror-refresh mirror not confirmed current`, in `cloudrun/policy-not-succeeding.json`, posts to the private channel `#one-data-platform-alerts` through the Slack notification channel `one-data-platform-alerts`. Its text carries the steps below.
- `oda-mirror-refresh manual refresh needed`, in `cloudrun/policy-manual-refresh-needed.json`, posts to `#data-team-engineering` through the Slack notification channel `oda-mirror #data-team-engineering`. It fires when OECD's file server refuses `oda-mirror-refresh` a release the mirror has not confirmed, and has given the mirror no answer for 50 minutes or more, and asks a colleague to run `manual-refresh.sh`, as [Manual refresh](#manual-refresh) describes. Until then the job retries on every run.

The rest of this section covers the first policy.

It fires when no execution has confirmed, for 24 hours and then one more hour, that the mirror holds OECD's current release of every dataset. A run of `oda-mirror-refresh` or `oda-mirror-ingest` that does prints one JSON line with `"event": "oda_mirror_current"`, and the log-based metric of the same name counts those lines from both jobs. Cloud Monitoring allows PromQL alerts on log-based metrics a lookback plus hold of at most 25 hours, so the policy counts those lines over 24 hours and fires once that count has stayed at zero for an hour. The policy covers a run that failed, a new OECD release the mirror has not caught up with, and a scheduler that stopped starting the job. A run with `--dry-run` or `--prune` prints no line and leaves the alert open. A run limited with `--dataset` that finds every dataset it names current prints the line. Cloud Monitoring closes the incident once the condition stops holding: the policy is evaluated hourly, so it closes about two hours after the next such line. The policy sets no `autoClose`, because Cloud Monitoring does not apply one to PromQL conditions.

When OECD publishes a release, OECD's file server may serve the new file a few hours before or after the SDMX API. A run that finds the old file waits, logging `Not current yet, waiting for OECD's new files`, and asks again on every run until OECD serves a file dated for the release: a new file whose `Last-Modified` is no earlier than one day before the release's `validFrom`, or the file the mirror holds if its `Last-Modified` is no earlier than `validFrom` itself. The alert fires once the mirror has waited more than 25 hours, and stays open until that file arrives or a maintainer accepts the file OECD serves, as [Accept the file OECD serves](#accept-the-file-oecd-serves) describes.

To respond:

1. Compare OECD's current release with the mirror's record of it. OECD's release of DAC1:

   ```bash
   curl -s -H 'Accept: application/vnd.sdmx.structure+json;version=1.0' \
     'https://sdmx.oecd.org/public/rest/contentconstraint/OECD.DCD.FSD/CR_A_DSD_DAC1@DF_DAC1/latest' \
     | jq '.data.contentConstraints[] | {version, validFrom}'
   ```

   DAC2A and DAC2B use `CR_A_DSD_DAC2@DF_DAC2A` and `CR_A_DSD_DAC2@DF_DAC2B` on the same host. CRS and Multisystem use `CR_A_DSD_CRS@DF_CRS` and `CR_A_DSD_MULTI@DF_MULTI` on `https://sdmx.oecd.org/dcd-public/rest/`. The mirror's record:

   ```bash
   curl -s https://bulk.developmentfinance.org/oecd/manifest.json | jq '.files[] | {object, checked_at, release}'
   ```

   An entry is current when its `release` has OECD's `version` and `valid_from` and a `confirmed_at`.

1. Find the latest execution and read its log:

   ```bash
   gcloud run jobs executions list --job oda-mirror-refresh --region europe-west1 --project prod-fin-observatory --limit 5
   gcloud run jobs executions describe EXECUTION --region europe-west1 --project prod-fin-observatory
   ```

   In Logs Explorer, filter on `resource.type="cloud_run_job"`, `resource.labels.job_name="oda-mirror-refresh"`, and `labels."run.googleapis.com/execution_name"="EXECUTION"`. For a manual refresh, put `oda-mirror-ingest` in place of `oda-mirror-refresh`. A failed dataset logs `<dataset>: refresh failed; its entry is unchanged.` with a traceback. A traceback ending in `Refresh the mirror from another machine with mirror/manual-refresh.sh.` names the release OECD published and says its file server refused Cloud Run with a Cloudflare challenge, a 403 or a 429.

1. If OECD's file server refused Cloud Run, run `mirror/manual-refresh.sh` from a clone of `main`, as [Manual refresh](#manual-refresh) describes. Its job execution prints the `oda_mirror_current` line when every dataset is current, and the alert closes about two hours later.

1. For any other failure, run the job again with `gcloud run jobs execute oda-mirror-refresh --region europe-west1 --project prod-fin-observatory --wait`. Anyone with access to the project can do this. If `executions list` shows no recent execution, check the scheduler job with `gcloud scheduler jobs describe oda-mirror-refresh-daily --location europe-west1 --project prod-fin-observatory`.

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

A run first reads each dataset's current release from OECD's SDMX API. The release is the dataflow's actual content constraint, `CR_A_<dataflow>`, with its version, `validFrom` and observation count. OECD's edge cache can answer a request for the latest CRS or Multisystem constraint with one up to 30 days old, so the run also asks for the versions that could follow it, and fails the dataset when OECD does not answer one of them. OECD changes the constraint when it publishes the dataset, about three times a year. A dataset whose manifest entry is confirmed for that release, and whose object the bucket holds at the recorded size, is current, and the run sends no request to OECD's file server. For any other dataset the run probes the file's version token, adding a time parameter to the file's address because the file server's edge cache can serve a copy several days old, and downloads the file from the same address when the token changed or the object is missing from the bucket or differs from the recorded size. The file's `Last-Modified` date decides whether the entry is confirmed for the release. A file with a new token confirms it when dated no earlier than one day before the release's `validFrom`. A file whose token is unchanged may belong to an earlier release published the same day, so it confirms the release only when dated no earlier than `validFrom` itself. A file dated too early leaves the dataset waiting for OECD's new file, and every later run probes again. A downloaded file is published even when its date is too early, since it is the file OECD serves. When either date is missing or unreadable, a file with a new token is confirmed and an unchanged one waits. The run refuses a download that is not a whole zip or parquet file. It exits 1 if any dataset failed, after refreshing the others: the SDMX API failed, OECD's file server refused the probe or the download, or the download was bad. A failed dataset keeps its previous manifest entry. A waiting dataset does not change the exit code.

A refresh deletes nothing. Objects it replaced stay in the bucket until a prune removes them, described in the next section.

One run at a time, refresh or prune, holds the lease `locks/oecd-refresh.json` in the bucket, which records the run's owner id, host, start time, and expiry 90 minutes later. That is longer than the job's one-hour timeout, and short enough that a lease left by a run the timeout killed expires half an hour later. A second run that finds a live lease exits 1 with the holder and expiry in its message and writes nothing. A run publishes the manifest only if no other process changed it since the run read it and the lease is still the run's own, and otherwise exits 1 without publishing or deleting anything. A refresh that names an object the bucket already holds copies the object onto itself, so its write time is new and a prune keeps it. A run that crashes leaves its lease live until it expires. If you are sure no refresh is running, clear it from `mirror/worker` with `npx wrangler r2 object delete developmentfinance-bulk/locks/oecd-refresh.json --remote`.

### Accept the file OECD serves

OECD can publish a release in its API and never post a new file for it. The mirror then waits, and the `mirror not confirmed current` alert stays open. Accept the file OECD serves when all of these hold:

- OECD's API release is days old.
- OECD's file server still serves the old file.
- OECD says that no new file is coming, or a comparison of the file with the API shows it.

`--accept-file` confirms the file whatever its date, and logs a warning when the date is too early or unknown. It needs at least one `--dataset`, works with `--dry-run`, and is refused with `--prune`, `--stage`, `--ingest-staged`, and `--status`. For DAC1:

```bash
gcloud run jobs execute oda-mirror-refresh --region europe-west1 --project prod-fin-observatory --args=--dataset=dac1,--accept-file
```

The run still asks OECD's file server for the file's version. If OECD refuses Cloud Run, run the refresher by hand with the same two arguments from a machine OECD serves.

## Prune old objects

Nothing deletes objects on a schedule. Each replaced file leaves its old object behind, so the bucket grows by the size of every file OECD republishes. Prune by hand when the bucket's size matters, for example once a quarter, with the same environment as above:

```bash
uv run --group mirror python -m scripts.mirror.refresh_oecd_mirror --prune --dry-run
uv run --group mirror python -m scripts.mirror.refresh_oecd_mirror --prune
```

The dry run lists the keys a prune would delete and writes nothing. A prune takes the lease, reads the live manifest and its ETag, and deletes each dataset's objects that the manifest does not name and that were written more than seven days ago. Before each delete it checks that the manifest still has the ETag it read and that the lease is still its own. At the first change it stops and exits 1, deleting nothing more, so it never removes an object a newly published manifest names. Run it again once the other run has finished. `--dataset` limits a prune as it limits a refresh. With no manifest in the bucket, a prune deletes nothing.

From Cloud Run, run `gcloud run jobs execute oda-mirror-refresh --region europe-west1 --project prod-fin-observatory --args=--prune --wait`.

## Manual refresh

OECD's file server challenges the Cloud Run job on most files, so the job cannot download a new release. `manual-refresh.sh` does the download on a colleague's machine, which OECD serves, and leaves the publishing to the job `oda-mirror-ingest`, which alone holds the R2 credentials.

An alert titled `OECD released new data: please run mirror/manual-refresh.sh` posts to `#data-team-engineering` when OECD's file server refuses the job a new release and the mirror has had no answer from it for 50 minutes or more. With hourly runs that is the second refused run in a row. The alert names each dataset and release, such as `crs 1.8, dac1 1.9`. Cloudflare in front of OECD's file server often refuses one request from Cloud Run and serves the same request seconds later, so the job retries a challenged or 403 request up to four more times, about 20 seconds apart, and spends at most 10 minutes a run on refused attempts and the waits between them. A download refused with a 429 is not retried, since the download code has already waited out the server's `Retry-After`. A dataset still refused fails, and the job tries again an hour later. To respond, pull `main` and run `mirror/manual-refresh.sh` as below. If the script says `OECD has not published the new files yet; try again in a few hours`, OECD has updated the release before its files; run it again later. Each later run that still cannot download the release repeats the alert, at most once every six hours.

The job writes one log line per run for the alert, with `"event": "oda_mirror_manual_refresh_needed"`, `severity` `ERROR`, and the datasets in `datasets`. It counts the 50 minutes from the later of two times in the release record: `first_seen`, when the job first read the release, and `last_answer`, when OECD's file server was last seen serving the mirror's file while the release was unconfirmed. A dataset the mirror holds no file for counts at once. A dataset refused before the 50 minutes are up logs `will retry on the next run` in place of the line. A failure of any other kind, a dry run, or a run that could not publish the manifest writes no line.

Run the script also when the `mirror not confirmed current` alert fires and the job's log says OECD's file server refused it, or when OECD announces a release of DAC1, DAC2A, DAC2B, CRS or Multisystem.

### Before the first run

- Clone the repository: `git clone https://github.com/ONEcampaign/oda_reader.git`.
- Install [uv](https://docs.astral.sh/uv/) and the [Google Cloud CLI](https://cloud.google.com/sdk/docs/install).
- Log in with `gcloud auth login`.
- Ask a maintainer to add your account to the Google group `dfo-mirror-refreshers@one.org`, set as `MANUAL_REFRESH_GROUP` in `cloudrun/deploy.sh`. The group may create and read objects in the staging bucket `gs://prod-fin-observatory-oda-mirror-staging`, which it cannot overwrite or delete, and run the job `oda-mirror-ingest` as deployed and read its executions. It cannot change that job's arguments or environment, and has no role on `oda-mirror-refresh`, the R2 secrets, or the project.

No Cloudflare or R2 credentials are needed.

### Run it

From the root of the clone:

```bash
git switch main && git pull
mirror/manual-refresh.sh
```

The script checks that `gcloud` and `uv` are installed, that gcloud has an active account, and that the checkout is on `main`, then works in two steps.

1. On your machine, the refresher reads the mirror's manifest from `https://bulk.developmentfinance.org/oecd/manifest.json` and each dataset's current release from OECD's SDMX API. A dataset the manifest confirms for that release is skipped without a request to OECD's file server. For each other dataset it asks OECD's file server for the file's version token. A new token means a download, checked as a refresh checks it and uploaded to the staging bucket as `oecd/<dataset>/<sha256><extension>`. The token the mirror already holds means the file has not changed, and the refresher stages a confirmation of a few hundred bytes, `oecd/<dataset>/confirm-<sha256>.json`, in place of the file. Each staged object carries OECD's URL, token and `Last-Modified`, and the release the refresher read.
1. The script runs the job `oda-mirror-ingest`, which runs the refresher with `--ingest-staged`, and waits, usually a few minutes. The job checks each staged object, publishes it, and deletes it from the staging bucket.

When the manifest already confirms every dataset, the script prints `Nothing to do` after step 1 and starts no job. When OECD's file server still serves the file the mirror holds, and that file is dated before the release's `validFrom`, step 1 logs that OECD has published the release but not yet the new file, and stages a confirmation. The job records the release, when the script first saw it, and when OECD's file server answered, without confirming it. A new file dated more than one day before `validFrom` is staged and published, and its dataset stays unconfirmed too. If step 1 staged nothing else, the script runs the job and then prints `OECD has not published the new files yet; try again in a few hours`. Datasets with a new file are published as usual. `--dataset NAME` limits step 1 to one dataset and can repeat. The script is safe to run again: an object already staged under the same name is left in place.

Success looks like this: the job execution completes, and the script ends with one line per dataset from the live manifest, each with a recent `checked_at` and `confirmed for release`. The job prints the `oda_mirror_current` line when every dataset is current, so the alert closes about two hours later.

A dataset whose file is dated too early for the release ends as `waiting for OECD's file for release ..., first read at <time>`. Run the script again in a few hours. If the release is days old and OECD is not going to post a new file, a maintainer can [accept the file OECD serves](#accept-the-file-oecd-serves). A manifest entry without a release record counts its release as first read at OECD's `validFrom`.

### Troubleshooting

- `OECD's file server refused the version request ... from this machine too`: Cloudflare challenges your network as well. Run the script later, or from another network, for example without a VPN. The datasets it did stage are still published.
- `gcloud storage cp exited ...` after a 403 or `PERMISSION_DENIED`: the account gcloud uses is not in the manual refresh group. Check the account with `gcloud auth list`, switch with `gcloud config set account ACCOUNT`, or ask a maintainer to add it.
- The job fails with `PERMISSION_DENIED`: the same cause.
- The job fails for another reason: the script prints the commands that read its log, which need a maintainer's access to the project. A line `rejected gs://...: <reason>` names a staged object the job refused and why, such as a SHA-256 that does not match its name or a release OECD has since replaced. The job deletes rejected objects, so running the script again stages afresh. `Another refresh holds locks/oecd-refresh.json` means the daily run or another manual refresh holds the lease. Run the script again after the expiry the message gives.

Objects the job never ingests are deleted by the bucket's lifecycle rule seven days after they were staged.

### What the job checks

The job cannot compare a staged file with OECD's, because OECD's file server challenges it. It publishes a staged file only if the file's SHA-256 matches its name and its metadata, its size matches its metadata, it is a whole zip or parquet file, its OECD URL is the one OECD's SDMX API gives now, and it was staged for the release the job reads from the SDMX API. A confirmation must name the token the manifest already holds, and the job judges a file or a confirmation by the `Last-Modified` date recorded in step 1, with the same rule as a refresh. Of several files staged for one dataset, the newest that passes every check is published and the older ones are deleted. When the newest is dated too early for the release, an older upload that is dated for it, and that was staged after the newest asked OECD's file server, is published over it. An object staged before the manifest entry's `checked_at` is skipped and deleted, because a later run has seen OECD serve the entry's file or confirmed the entry, and the object could roll it back. A published object sets `checked_at` to its stage time: the time the colleague's machine recorded before it asked OECD's file server, or the object's creation time in the bucket when that is earlier. Beyond these checks, trust in a staged file rests on who may write the staging bucket: the members of the manual refresh group.

A file OECD republishes without changing the dataset's content constraint goes unseen. So does CRS or Multisystem data OECD loads again under the same version, for up to 30 days, while OECD's edge cache holds the older constraint. In that time two machines can read different `validFrom` dates for the same version. The ingest then rejects a staged file as belonging to another release, and hourly runs in two regions can judge the same file against different dates, so a dataset can return to waiting, and the `mirror not confirmed current` alert can fire, while the mirror's file is right. Neither the hourly job nor a manual refresh asks OECD's file server about a dataset the manifest confirms for the current release, unless its entry lacks OECD's `Last-Modified` date, which the next probe records.

A maintainer with the R2 credentials can still refresh without the job, as in [Run the refresher by hand](#run-the-refresher-by-hand).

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

Objects are `oecd/<dataset>/<sha256><extension>`, immutable and cached for a year. The manifest, `oecd/manifest.json`, is cached for five minutes and written last in each run, so a reader never sees an entry whose object is missing.

Each manifest entry, keyed by OECD's URL, holds the fields `oda_reader` reads: OECD's version token, the object, its size and SHA-256, OECD's `Last-Modified` header, the annotation's `label_release`, and `checked_at`, the last time a run stored the file or confirmed the copy is OECD's current release, by OECD's file server or, for an entry with `Last-Modified`, by the content constraint. A manual refresh sets `checked_at` to the time the colleague's machine asked OECD's file server. The refresher adds two fields that `oda_reader` ignores. `release` is the latest release the refresher read: `version`, `valid_from` and `obs_count` from the content constraint, `first_seen`, `confirmed_at`, when the mirror confirmed its copy for that release, or null while it waits, and `last_answer`, when OECD's file server was last seen serving the entry's file while the release was unconfirmed, or null. `downloaded_release` is the release current when the entry's file was downloaded, or null for a file downloaded before the refresher recorded releases. A refresh deletes nothing, and a prune keeps every object the live manifest names and any object written in the last seven days. The bucket is private, and only the Worker serves it publicly.
