# Changelog for oda_reader

## 1.18.3 (2026-12-22)

- **Adds `release_info(dataset)`, which says where a bulk file's release token came from.** It returns
  a `ReleaseInfo` with the file's OECD address, release token, readable release id and `Last-Modified`
  time, and whether the OECD or the bulk-file mirror gave them. A program that watches for new
  releases can use it to tell a newer file from an older mirror copy. It uses the mirror when
  `release()` does, downloads nothing and does not read the bulk file cache. It raises `ConnectionError` when
  neither source gives a token.

## 1.18.2 (2026-12-19)

- **New bulk files and releases are found sooner.** The OECD's servers keep copies of their answers
  and return the copy when the same address is asked again: for up to 30 days for the API of CRS,
  CPA and Multisystem, two hours for DAC1 and DAC2, and several days for bulk files. On 18 December
  2026 the copy of the DAC1 file was 5.5 days old, and `label_release()` still gave v20261006 for
  CRS and Multisystem after the OECD's listing said v20261218. ODA Reader now adds the hour to the
  addresses it asks. It reads a replaced bulk file within about an hour, and its release label,
  address and version within about a day. `refresh=True` asks the OECD itself.

- **Data the OECD replaces under the same version is found within about a day for CRS, CPA and
  Multisystem too.** It could stay hidden for 30 days. This applies to `download_crs()`,
  `download_cpa()` and `download_multisystem()` when the query ends with a year or has no end. When
  the OECD still answers with data from before the replacement, the `download_*()` functions return
  it with a warning and do not cache it.

- **Finding the latest version takes one request.** 1.18.1 also asked for the versions that could
  follow. When the OECD refuses the new form of address, ODA Reader asks the plain one and logs a
  warning that the answer may be old.

- **The message of `BulkDownloadChallengeError` links to the OECD's current file.** The link is also
  in the new attribute `browser_url`, and `register_bulk_file()` accepts it as `url`.

## 1.18.1 (2026-12-18)

- **API queries for CRS, CPA and Multisystem find a new release within a day of the OECD loading it.** The
  OECD's servers keep answers about these datasets for up to 30 days, and `oda_reader` read the
  version with data from such an answer. On 18 December 2026 `download_crs()` and
  `download_multisystem()` still read version 1.7, which ends in 2024, after the OECD had loaded
  1.8 with data for 2025, and `clear_version_cache()` made no difference. A lookup of the latest
  version now also asks for the versions that could follow the one named, which those servers do
  not hold an old answer for. This adds at least three small requests per dataflow a day. When one
  of them fails, the newest version found is used, a warning is logged and the OECD is asked again
  after five minutes. DAC1, DAC2a and DAC2b are looked up as before, and so are the bulk files.

- **A cached bulk file is no longer replaced by an older one.** The OECD's file server can answer
  with a file it has since replaced. When the mirror had already delivered the new file, the next
  call downloaded the old one over it. The copy with the later `Last-Modified` date now stays for 30
  days after its download, and `release()` returns its token. After that the file the OECD offers
  is taken, so a file it withdraws does not stay for good. `refresh=True` still takes whatever the
  OECD serves.

- **Answers read from the HTTP cache no longer count towards the limit of 20 requests a minute.** A
  script that read several datasets from the cache could sleep for most of a minute.

- **Corrects what 1.18.0 said about data the OECD replaces under the same version.** For DAC1,
  DAC2a and DAC2b a replacement is read within about a day. For CRS, CPA and Multisystem the
  OECD's servers can return the old data, and the old date it was loaded, for up to 30 days, and
  an answer read in that time is kept for up to seven days more. `clear_cache()` gets the new data
  only once those 30 days have passed. A new version is found within a day.

## 1.18.0 (2026-12-18)

- **Adds `download_cpa_file(year)`, which downloads the OECD's Country Programmable Aid file for
  one year, from 2010 on.** The API that `download_cpa()` reads holds 2022 to 2024. The OECD publishes
  the files in thousands of dollars, and the reader converts them to millions, the unit of the API
  and the CRS files. A file with a record of more or fewer fields than its header is refused, since
  the OECD has published such files and their columns cannot be trusted. Closes #39.

- **A yearly CRS or zipped CSV bulk file whose records are wider than its header is refused.** pandas
  took the first field as the index and moved every other value one column to the left.

- **Downloads read the newest dataflow version that has data.** The OECD publishes a new dataflow
  version before it loads the version's data, and until then a query for it answers 404. The
  OECD listed Multisystem 1.8 with no data while 1.7 held the dataset, so `download_multisystem()`
  raised `ConnectionError`. A lookup of the latest version now reads the dataflow's content
  constraint, which names the version whose data is loaded. This adds one request per dataflow a
  day. When the constraint cannot be read, the last version known to have data is used, else the
  newest one published. A warning is logged and the OECD is asked again after five minutes. An explicit `dataflow_version` is read as given. The bulk readers still take
  the current files from the newest version published, whether or not it has data.

- **API queries read data the OECD has replaced under the same version.** `download_dac1()` and the
  other API readers kept each processed result until `clear_cache()`, so a later load of data never
  reached a call made before it. The OECD loaded new CPA data on 16 December 2026 and left the version at
  1.6. The content constraint dates each load, and a result from before the latest load is now
  read again. The date is looked up once a day, and `clear_version_cache()` looks it up at once.
  A result is kept for at most seven days, and expired ones are deleted from disk.

- **A 404 for a version with no data yet is no longer cached.** It was kept for seven days, so a
  call kept failing after the OECD loaded the data. The error now says the data is not loaded. A
  cached 404 for a version the OECD had not published is asked again.

## 1.17.0 (2026-12-14)

- **Falls back to a mirror of the bulk files when OECD's file server refuses a download.** A
  Cloudflare challenge, a 403 or a 429 (once the retries are spent) on a download or a version
  request sends the call to the mirror. The mirror at `https://bulk.developmentfinance.org/oecd/`
  holds byte-identical copies of the `crs`, `crs-reduced`, `dac1`, `dac2a`, `dac2b` and
  `multisystem` files, refreshed once a day. A download from it is checked against the size and
  SHA-256 in the mirror's manifest and cached under OECD's URL and release token, so `scan()`,
  `lease()`, `release()` and the bulk readers treat it as OECD's file. A request OECD answers
  never reads the mirror. A cached copy newer than the mirror's and a file put in with
  `register_bulk_file` stay in place. OECD's `Last-Modified` dates for the two copies decide which
  is newer, and a file cached before 1.16.0, which has no date, is judged by its download time.
  When the cache holds the mirror's copy and OECD refuses the download, the call checks the cached
  file's SHA-256, again only after the file's size or modification time changes, and serves it with a warning, keeping its source, expiry and any registration. The
  warning names both versions when OECD announces a newer file. A cached file that does not match
  is replaced by a checked download of the mirror's copy. When the mirror cannot serve the file the call raises OECD's refusal,
  `BulkDownloadChallengeError` or `BulkDownloadHTTPError`, with a note saying why. A mirror copy
  usually lags OECD by under a day, but a dataset the refresher cannot refresh keeps its last copy
  until it can, and ODA Reader sets no age limit. The warning logged on each use of a mirror copy
  gives the time the mirror last saw the file on OECD. `ODA_READER_BULK_MIRROR=off` disables the
  mirror, and an `https` base URL points it elsewhere. Any other value raises `ValueError` on an
  online read.

- **`cache_info()` reports where each file came from.** `BulkFileInfo` gains `source`, one of
  `"download"`, `"mirror"` and `"registered"`. It is the last field and defaults to `"download"`,
  so a `BulkFileInfo` built with the 1.16.0 arguments still works.

- **`release()` returns the mirror's token when OECD's file server refuses its version
  request** and the cache holds neither a newer copy nor the mirror's own bytes. With nothing
  cached, it no longer raises `BulkFileNotCachedError` when the mirror holds the file. Online,
  a copy cached under a URL OECD has retired no longer stands in for the current file, so
  `release()` raises `BulkFileNotCachedError` where 1.16.0 returned that copy's token.

- **Adds `label_release()`, which returns the release id OECD appends to a bulk dataset's
  annotation label**, such as `v20261006`, with one request for the dataflow annotations and no
  download, or `None` for DAC1, DAC2A and DAC2B, whose labels carry none.
  `ScannedTable.label_release` and `BulkFileInfo.label_release` carry Multisystem's id as well
  as CRS's, and `published` can differ from the date in either.

- **A file from the mirror reports OECD's publish date.** The mirror's manifest records the
  `Last-Modified` header OECD served each file with, and `ScannedTable.published` and
  `BulkFileInfo.published` give its date for a mirror copy, as they do for a download from OECD.
  It is `None` for a copy taken from the mirror before the manifest recorded the header.

- **Warns when the mirror's copy is of an older release than OECD's annotation names.** When OECD
  refuses the version request and the copy served or reported came from the mirror, now or
  earlier, `scan()`, `lease()`, `release()` and the bulk readers compare the mirror's
  `label_release` with the id in OECD's annotation label. They log a warning when the mirror's id
  is older, or when either id is not of the form `vYYYYMMDD` or `vYYYYMMDD-N`, and the warning
  gives the time the mirror last saw OECD serve its copy. DAC1, DAC2A and DAC2B labels carry no
  id, so they get no warning. A copy OECD delivered gets no warning, even when it is the file the
  mirror holds.

- **`label_release` names the bytes delivered.** A copy from the mirror takes the id the manifest
  records for it, or the annotation's id when OECD's version request announced the mirror's token.
  A copy from OECD takes the annotation's id only when the version request announced its token.

- `Delivery` is a frozen dataclass and gains `source`, `"download"` or `"mirror"`,
  `content_hash`, the `sha256:<hex>` digest of the bytes when the fetcher knows it, and `release`,
  the readable release id of the bytes when the fetcher knows it. A fetch records `release` as the
  record's release. All three are keyword-only and default, so
  `Delivery(token, kind, last_modified)` and 2-tuple fetchers still work. Code that unpacked or
  indexed a `Delivery` reads its fields by name.

- **`refresh=True` on `scan()`, `lease()`, `release()` and `label_release()` also bypasses the
  cached latest dataflow version.** A refreshed call resolves the version the OECD publishes at
  the time of the call, with no need for `clear_version_cache()` first. Calls without `refresh`
  keep using the cache.

- **A `save_to_path` that is a URL such as `gs://bucket/x` raises `ValueError` before any
  download.** The bulk download functions and `download_crdf_file` used to read it as a relative
  path and write a local `gs:` directory.

- **`download_aiddata` checks `save_to_path` before downloading.** It raises `ValueError` for an
  existing directory, a local path whose parent is not a directory, and a URL that `Path` collapsed
  to one slash, such as `gs:/bucket/x.parquet`. An intact URL such as `gs://bucket/x.parquet` still
  reaches `DataFrame.to_parquet`, which writes it through fsspec.

- **`bulk_download_aiddata` saves the file with a `.parquet` suffix.** It wrote Parquet bytes to a
  file named `.xlsx`.

## 1.16.0 (2026-10-29)

- **`scan()`, `lease()` and `release()` accept `"dac2b"`.** DAC2B is converted from its zipped CSV
  with the DAC2A column names, as its CSV has the same header.

- **`ScannedTable` and `BulkFileInfo` gain `published`**, the UTC date of the `Last-Modified`
  header of the response that delivered the bytes, for every dataset. It is `None` for a file
  registered with `register_bulk_file`, a file cached by an earlier version and a response without
  the header. For CRS it can differ from the date in `label_release`.

- `oda_reader._cache` exports `Delivery`, which a `CacheEntry.fetcher` may return in place of its
  `(token, kind)` pair, with the response's `Last-Modified` header as `last_modified`. Fetchers
  that return a 2-tuple still work.

## 1.15.0 (2026-10-28)

- **Adds `lease()`, which scans like `scan()` and keeps the Parquet file until the lease is
  closed.** It returns a `TableLease` with `table` (the `ScannedTable`) and `close()`, and works
  as a context manager. While it is open, no later `scan()` or expiry sweep deletes its file,
  however many releases follow, so a DuckDB view on the path keeps reading. The lease holds only
  while the `TableLease` object is kept: one dropped without `close()` is released at once. Each
  lease is an exclusive file lock of its own beside the Parquet file. The prune skips a file
  whose lease it cannot lock and removes lease files whose holder has exited, so a crashed
  process holds nothing. Clearing the cache deletes leased files.

## 1.14.0 (2026-10-27)

- **Adds `scan()`, which returns DAC1, DAC2A, CRS or Multisystem as one local Parquet file** that
  DuckDB, Polars or PyArrow query in place. It returns a frozen `ScannedTable` with `path`,
  `release`, `label_release`, `downloaded` and `columns`. The path is named for its release, so
  its bytes stay the same after a newer release is downloaded; the files of the current and the
  previous release are kept until the cache is cleared, also after OECD moves a dataset to a new
  URL, and older ones are deleted. CRS is served as a hard link to the cached
  Parquet. DAC1, DAC2A and Multisystem are streamed from their zipped CSV into Parquet beside the
  cached zip, once per release token, with an atomic write and row groups of 122,880 rows.
  Converted columns
  are snake_case and unique case-insensitively, using the names `download_dac1()`,
  `download_dac2a()` and the CRS Parquet already use: `DONOR` and `Donor` become `donor_code` and
  `donor_name`, Multisystem's `AidToOrThru` becomes `aid_to_or_thru`. DAC1's and DAC2A's `Year`
  column, a copy of `TIME`, is dropped. On the current release the DAC2A conversion takes about 6
  seconds and 0.5 GB of memory.

- **Adds `release()`, which returns a bulk dataset's release token**: the file host's ETag, else
  Last-Modified, for every dataset. A cached file with neither is named by the SHA-256 of its
  bytes. A download records the token its own response carried, so the token names the cached
  bytes even when OECD republishes during the download. The download time is kept apart from the
  token, so two copies of one file share a token, and `scan()` reports the same token for the
  same file. CRS's readable release id from the
  dataflow annotation, such as `v20260803`, is `label_release` on `ScannedTable` and
  `BulkFileInfo`.

- **Adds a public `cache_info()`**, which lists the bulk file cache as `BulkFileInfo` records:
  `dataset`, `release`, `label_release`, `downloaded`, `size_bytes`, `derived_bytes` (the
  Parquet files `scan()` made from it), `stale` and `path`. The `cache_info`
  decorator in `oda_reader._cache` keeps its name.

- **`scan()`, `release()` and `cache_info()` take `cache_dir=`**, a cache root for that call only.
  `scan()` and `release()` also take `offline=True`, which raises `BulkFileNotCachedError` on a
  cold cache, and `refresh=True`.

- **The deprecation warnings on `clear_cache`, `set_cache_dir`, `enable_cache` and
  `disable_cache` fire only alongside oda-data 2.x or earlier.** oda-data 3 users see none. The
  functions are unchanged.

- `CacheManager` gains `find_record()`, `set_content_hash()`, `link_payload()` and
  `remove_older_releases()`. A `CacheEntry.fetcher` returns the `(token, kind)` validator of the
  response that delivered the file, or `None`. `CacheEntry`
  gains `release`, and `list_records()` reports each entry's `flow_url`, `label`, `release` and
  `content_hash`. Clearing or expiring a bulk file also deletes the Parquet files `scan()` made
  from it. `download_*` and `bulk_download_*` return what they returned in 1.13.0.

- **DAC2B measure 2260 converts to .Stat 260.** The OECD reports measure 2260 (private sector
  instruments, net) from 2023, and the measure mapping had no entry for it, so `download_dac2b`
  raised `Unmapped DAC2B measure code(s): [2260]` on current data. The code now converts to 260.

- **Downloads read the latest dataflow version by default.** Each table module pinned a version,
  and the OECD keeps superseded versions online with their data frozen, so the pinned version
  answered with a 200 and no 2025 data. The `download_*` functions now look up the latest
  published version and read it, repeating the lookup after a day in a long-running process. The
  defaults move as follows:

  | Table       | Was | Now |
  | ----------- | --- | --- |
  | DAC1        | 1.8 | 1.8 |
  | DAC2A       | 1.4 | 1.7 |
  | DAC2B       | 1.7 | 1.8 |
  | CRS         | 1.6 | 1.7 |
  | Multisystem | 1.6 | 1.7 |
  | CPA         | 1.4 | 1.5 |

  The superseded versions stop at 2024, where the latest versions have 2025. Pass
  `dataflow_version=` to pin a version.

- **Query keys are built by dimension ID.** `QueryBuilder` placed each filter by a hardcoded
  position and checked only the number of dimensions, so a version that reordered dimensions
  (DSD_DAC1 1.5 and 1.8 have the same seven in a different order) could send a filter to the wrong
  position. The key now follows the dimension order of the resolved version's data structure. A
  filter on a dimension the version lacks raises a `ValueError` naming the dimension, dataflow and
  version. A dimension the package has no filter for is read unfiltered, with a warning.
  `QueryBuilder` takes `dimensions=` to set the order, and without it follows each table's latest
  order.

- **Clearer errors for no matching data and a missing version.** A response with no records
  raises a `ConnectionError` saying that no data matches the filters. A response naming a missing
  dataflow or data structure raises a `ConnectionError` that suggests `clear_version_cache()` or
  another `dataflow_version`. A pinned `dataflow_version` the OECD does not publish raises a
  `ConnectionError` saying so, and that omitting `dataflow_version` reads the latest. Any other
  failure reports the HTTP status and body. A failed
  metadata lookup with nothing cached raises a `ConnectionError`. `common.get_data_from_api` no
  longer retries a missing version with the latest.

- **Removes the `DATAFLOW_VERSION` constants and `version_discovery.get_dimension_count`.** The
  constants in the `dac1`, `dac2a`, `dac2b`, `crs`, `multisystem` and `cpa` modules held the
  pinned versions. `get_dimension_count` compared the number of dimensions only. Use
  `dataflow_version=` to pin a version and `version_discovery.resolve_dataflow` to read a
  version's dimensions.

## 1.13.1 (2026-10-27)

- **EU Institutions converts to donor code 918 again.** The DAC1 and DAC2 codelists list both 918
  and 20918 under the API code `4EU001`, and since 1.7.0 the conversion to .Stat codes kept
  whichever came last in the mapping file, so EU Institutions came out as 20918 in DAC1, DAC2A,
  DAC2B, CRS and Multisystem data. `area_code_corrections.json` now decides every API code that
  more than one .Stat code shares, and a clash with no correction raises a `ValueError` naming the
  codes. The codelist refresh script refuses to write mappings with an undecided clash. Data
  downloaded with 1.7.0 to 1.13.0 has 20918 for EU Institutions; cached DataFrames refresh with the
  new version.

- **`map_area_codes` takes `area_code_lookup=`.** It expects the `{API code: .Stat code}` lookup
  that `build_area_code_lookup` returns, raises `TypeError` when given the old
  `{.Stat code: API code}` mapping, and logs a warning naming API codes with no .Stat code. Those
  rows were already left empty. `area_code_mapping()` returns the same mapping as before.

## 1.13.0 (2026-10-27)

- **Importing `oda_reader` no longer configures the root logger.** The package called
  `logging.basicConfig(level=logging.INFO, ...)` at import, which gave the host application a
  stderr handler, an INFO level and oda_reader's message format. If the application configured
  logging after the import, its own `basicConfig` did nothing. The package now leaves logging to
  the application, so by default only warnings and errors show. To get the INFO messages back,
  configure logging in your application:

  ```python
  import logging

  logging.basicConfig(level=logging.INFO)
  ```

  To raise only oda_reader, add a handler and set the level on its logger with
  `logging.getLogger("oda_reader").setLevel(logging.INFO)`. To silence it, set that level to
  `logging.ERROR`.

- **Every package message goes through a logger under `oda_reader`.** Each module logs with
  `logging.getLogger(__name__)`, sets no handler or level, and propagates to the application's
  logging. The package's messages used to be split between the `oda_importer` and `oda_reader`
  loggers. [`advanced.md` in v1.13.0](https://github.com/ONEcampaign/oda_reader/blob/v1.13.0/docs/docs/advanced.md)
  documents how to turn the logging up or down.

- **The `oda_importer` logger name is deprecated and removed in 2.0.** Setting a level on it or
  adding a handler (including with `propagate = False`) still applies to the package's messages
  and emits a `DeprecationWarning`. Three cases no longer work. A `dictConfig` or `fileConfig`
  that names `oda_importer` and keeps the default `disable_existing_loggers` silences the
  package's loggers, warnings included, so rename the key to `oda_reader`. Setting `.disabled`
  on `oda_importer` or adding a logger-level filter to it has no effect on the package's
  messages. Adding a filter still emits the `DeprecationWarning`. `oda_reader.common.logger` is the
  deprecated `oda_importer` logger and follows the same rules.

## 1.12.0 (2026-10-21)

- **Adds `download_crdf()`, `download_crdf_file()` and `list_crdf_files()`** for the OECD
  Climate-Related Development Finance workbooks at `webfs.oecd.org/climate/`, read over plain
  HTTP from either perspective. File names come from the live folder listing, and each year is
  read from the narrowest workbook that holds it. Every header layout, current and archived,
  maps to one set of columns through `schemas/mappings/crdf_schema.json`, with `price_year`,
  `vintage`, `source_file`, `file_version` and `file_version_kind` added to each row.
  `file_version` is the file host's validator for the cached copy read, and `file_version_kind`
  says whether it is an `etag` or a `last_modified` date. An unknown layout raises
  `CRDFSchemaError`, which lists the unmapped and missing columns. A folder listing entry that is
  not a plain file name also raises `CRDFSchemaError`.
- **Adds `register_bulk_file()` for bulk files downloaded in a browser.** It validates the file,
  copies it into the bulk file cache under the key a download would use, and returns the cached
  path. A registered entry never expires, so the TTL sweep never deletes it. Online reads serve it
  while the file host's version token matches the one recorded, or cannot be read, and download
  a republished file when the token changes. `dataset` takes `"crs"`, `"crs-reduced"`,
  `"dac1"`, `"dac2a"`, `"dac2b"` or `"multisystem"`. Bulk files download whole, a single-byte
  request reads the version token first, and a renamed file still resolves: online reads take
  the name from the SDMX dataflow annotations and offline reads find the copy by dataset.
- **Adds `offline=True` to `bulk_download_crs()`, the DAC1, DAC2a, DAC2b and multisystem bulk
  readers, and `bulk_download_parquet()`.** The reader makes no network request and reads the
  cached or registered copy whatever its age. With nothing cached it raises the new
  `BulkFileNotCachedError`, which prints the `register_bulk_file` call. A CRS year file
  registers with `url=` and reads offline through `bulk_download_parquet(url=..., offline=True)`.
- **`BulkDownloadChallengeError` prints the fix.** Its message names the file to download in a
  browser and the `register_bulk_file` call that registers it, including the version token the
  reader saw. The error gains `filename`, `dataset` and `version` attributes.
- **Bulk downloads honour `Retry-After` on 429 and 503.** A wait of up to 300 seconds is taken
  and the request retried, up to three times. A longer wait, a missing header or a fourth
  throttled response raises `BulkDownloadHTTPError`, which now carries `retry_after`.
- **Adds `CRS_BULK_LABEL` and `CRS_REDUCED_BULK_LABEL`** to `oda_reader.crs`. `CacheManager`
  gains `register()`, `find_entry()` and `snapshot()`, and `list_records()` reports each entry's
  `source` and `url`.
- **The bulk-file cache keeps a dataset's only copy past its TTL.** In 1.11.4 the startup sweep
  deleted every downloaded file past its TTL, including a dataset's only copy, which a scripted
  download may not be able to replace. The sweep now deletes an expired download only when a
  newer copy of the same dataset is cached. An only copy stays: an online read refetches it and
  an offline read uses it. A file downloaded by URL alone stays until a download replaces it or
  the cache is cleared.
- **A bulk URL with spaces and its `%20` form share one cache entry.** Registration, downloads
  and offline reads all key the cache on the percent-encoded URL.
- **A cache hit fills in the URL and dataset a cached record lacks**, so a file downloaded before
  they were recorded becomes readable with `offline=True`.
- **A dataset with two cached copies reads the one stored last**, even when both were stored
  within the same second.
- **Each CRDF workbook is read from a private snapshot of the cached copy**, so a concurrent
  refresh cannot mix two revisions in one read or label rows with another revision's version.
- **A corrupt download no longer replaces a cached copy.** A download is validated before it
  reaches the cache and deleted if it fails, so the copy already there stays readable, and the
  read raises `BulkPayloadCorruptError`.

## 1.11.4 (2026-10-21)

- **The bulk-file cache keeps every file it downloads until its TTL.** It used to keep only the
  two most recently downloaded bulk files across all datasets, so a pipeline using three or more
  (for example CRS, DAC1 and DAC2a) downloaded every file again on each run. Each URL has one
  cache entry and a new version overwrites it in place, so the cache now deletes an entry only
  once it is past its TTL. `CacheManager` no longer takes `keep_n`.
- **Bulk files have a 90-day TTL, up from 30.** The ETag check catches a republish on any call,
  so the TTL only matters when that check fails.

## 1.11.3 (2026-10-21)

- **Bulk downloads identify as oda-reader.** Requests to OECD's bulk-file host send
  `oda-reader/<version>` as the User-Agent, the same one the codelist fetcher uses, and no
  longer send a Chrome User-Agent or browser `Sec-Fetch-*` and `sec-ch-ua` headers. They keep
  `Upgrade-Insecure-Requests: 1`, because the host's Cloudflare front end challenges a request
  that lacks it.
- **CRS and Multisystem bulk downloads detect a file rewritten under an unchanged label date.**
  Every bulk file's publication-version token now comes from the file host's `ETag` (falling
  back to `Last-Modified`). The annotation label's `-vYYYYMMDD` stamp is no longer a token. When
  the token request fails, a cached file stays in use until the 30-day TTL.

## 1.11.2 (2026-09-15)

- **DAC1, DAC2a and DAC2b bulk downloads detect republished files again on hosts that reject
  HEAD.** The publication-version token now comes from a one-byte ranged GET against the
  resolved URL, reading `ETag` (falling back to `Last-Modified`). A failed token lookup logs
  one warning per URL per process naming the HTTP status or the Cloudflare Ray ID, and cache
  invalidation falls back to the 30-day TTL.

## 1.11.1 (2026-09-09)

- **Reports Cloudflare challenges on OECD bulk downloads.** `BulkDownloadChallengeError` carries
  the HTTP status, URL, a bounded response preview, and the Cloudflare Ray ID. It remains a
  subclass of `BulkDownloadHTTPError` and `ConnectionError`. Challenges and other 403 responses
  raise after the first response, while a 404 triggers one metadata refresh. Response previews
  are capped at 1 KiB, and a failed preview read preserves the original diagnosis.
- **Adds an opt-in live check for stable bulk URLs.** The check uses a one-byte Range GET. The
  bulk-download guide also explains filtered SDMX API fallbacks and their schema differences,
  including the DAC1 API's omission of the bulk-file `PART` dimension.
- **Raises the docs-only `mkdocs-material` dependency to 9.7.7.** This version fixes
  [GHSA-xvg9-69gf-fjrf](https://github.com/squidfunk/mkdocs-material/security/advisories/GHSA-xvg9-69gf-fjrf),
  a DOM XSS in the optional search-suggestion feature. ODA Reader uses the default search
  configuration. The new dependency floor also removes the vulnerable version from `uv.lock`.

## 1.11.0 (2026-09-09)

- **Adds `download_dac2b()` and `bulk_download_dac2b()`** for DAC2b (`DSD_DAC2@DF_DAC2B`, version
  1.7), Other Official Flows and export credits. DAC2b shares DAC2a's dimensions, dimension
  order, and CSV schema (both dataflows live under `DSD_DAC2`), so it reuses the same filter
  builder and schema translation. Only the `measure` codes differ: OOF and export-credit
  aggregates such as `2204` OOF loans disbursements and `2292` export credits gross. Unlike
  DAC2a's, DAC2b's API `MEASURE` codes are not already in .Stat numbering. On the default path
  (`dotstat_codes=True`), `download_dac2b()` now converts the returned `aidtype_code` from the
  API's numbering to .Stat numbering (`2204` → `204`, `2292` → `292`, and so on for all 13 codes),
  via an explicit mapping table, matching the codes `bulk_download_dac2b()`'s bulk file carries.
  `filters={"measure": ...}` still takes the API code, since filters are sent before conversion
  runs. An unmapped code raises `ValueError` rather than silently becoming `NaN`.
- **Corrected the Sub-Saharan Africa examples for both DAC2a and DAC2b.** `docs/docs/datasets.md`
  passed the .Stat area code `289` as a `recipient` filter. Filters reach the API before any code
  conversion, so the query raised rather than returning the region, and `289` denotes the
  unspecified residual rather than the region in any case. Both now pass the API code `F6`.
- **The DAC2b bulk file uses the legacy .Stat schema, not the API's 26-column layout.** OECD
  publishes it as one zipped CSV, 20.6 MB compressed and 2,281,210 rows, expanding to 459.8 MB.
  Its 14 columns pair a code with a label for each dimension (`RECIPIENT`/`Recipient`,
  `DONOR`/`Donor`, `PART`/`Part`, `AIDTYPE`/`Aid type`, `DATATYPE`/`Amount type`, `TIME`/`Year`,
  plus `Value` and `Flags`), the same layout `bulk_download_dac1()` and `bulk_download_dac2a()`
  use. The bulk file carries a `PART` dimension the API dataflow does not expose, and its
  `AIDTYPE` codes are legacy .Stat aid types, not the API's `MEASURE` codes. `Flags` is empty
  throughout the current release and reads as `float64` NaN, the same unstable-dtype caveat
  DAC1's bulk file carries.
- **Renames the DAC2 filter builder and schema-translation function to be DAC2-generic**, since
  both now serve DAC2a and DAC2b: `QueryBuilder.build_dac2a_filter` is now `build_dac2_filter`,
  and `convert_dac2a_to_dotstat_codes` is now `convert_dac2_to_dotstat_codes`. Both old names still
  work. They emit a `DeprecationWarning` and delegate to the new name, so existing calls to
  `build_dac2a_filter`, `convert_dac2a_to_dotstat_codes`, or `get_available_filters("dac2a")` are
  unaffected.
- **Renames the shared DAC2 schema mapping file** from `dac2a_dotstat.json` to `dac2_dotstat.json`.
  `read_schema_translation("dac2a")` and `read_schema_translation("dac2b")` both resolve to it
  through the existing alias mechanism (the same one `cpa` uses to reuse the CRS schema), so
  callers are unaffected.
- **Corrects the docs for `bulk_download_dac2a()`'s bulk file columns.** They were previously
  documented as PascalCase (`DonorCode`, `RecipientCode`), but the file returns the same 14
  paired code/label columns as `bulk_download_dac1()` and `bulk_download_dac2b()`:
  `RECIPIENT`/`Recipient`, `DONOR`/`Donor`, `PART`/`Part`, `AIDTYPE`/`Aid type`,
  `DATATYPE`/`Amount type`, `TIME`/`Year`, plus `Value` and `Flags`.

## 1.10.0 (2026-08-13)

- **Raises the Python floor to 3.12.** `requires-python` moves from `>=3.11` to `>=3.12`, the
  `Programming Language :: Python :: 3.11` classifier is dropped, and `ruff`'s `target-version` and
  `ty`'s `python-version` move to `3.12` to match. CI drops the `3.11` leg from the test matrix and
  picks up `3.14`, keeping three versions under test.
- **Moves `pandas-stubs` out of runtime dependencies.** It is a type-stub package that ships no
  runtime code — only `ty` reads it — so pinning it in `[project].dependencies` forced every
  consumer to install stubs they would never import. It now lives in the `dev` group, and its cap
  relaxes from `~=2.3.3` to `>=2.3.3`.
- **Adopts the bblocks family contract.** `.copier-answers.yml` now records `preset: family`,
  bringing `oda_reader` under `bblocks-projects doctor`'s contract checks.
- **Breaking: cache directory resolution now delegates to `readerkit.resolve_cache_dir`,
  changing the on-disk cache path and orphaning every existing cache.** `ODA_READER_CACHE_DIR`
  still redirects the root exactly as before, and `set_cache_dir()` / `reset_cache_dir()` /
  `get_cache_dir()` keep their names and signatures — but the resolved path now nests under a
  schema and app segment readerkit owns. With no override, the default moves from
  `~/Library/Caches/oda-reader/1.10.0` to `~/Library/Caches/readerkit/v1/oda-reader/1.10.0`
  (paths shown for macOS; XDG paths shift the same way on Linux). A `set_cache_dir(path)`
  override or an `ODA_READER_CACHE_DIR` value is now treated as a _root_ rather than the exact
  final directory: readerkit appends `v1/oda-reader/1.10.0` beneath it, whereas previously those
  two branches returned the configured path verbatim, with no version segment — only the
  platform-default branch was version-segmented before this release. For a default-path user
  this costs one re-download, on upgrade. For anyone pinning `ODA_READER_CACHE_DIR` or calling
  `set_cache_dir()` — a CI job or a shared workstation, say — it is not one-time: every branch
  now appends the full `oda_reader` version, so the resolved path changes on **every** release,
  including patch releases, and each one re-downloads and re-caches everything from scratch at
  the new path. The previous version's directory is left behind with nothing to reclaim it —
  the cache-eviction and legacy-cleanup helpers only ever see the current version's directory,
  never its siblings. `BBLOCKS_CACHE_DIR` is added as a new family-wide fallback, below the env
  var and above the platform default. Adds `readerkit` as a runtime dependency; the HTTP session
  layer (`requests`/`requests-cache`) is unchanged in this release.

## 1.9.0 (2026-08-05)

- **Adds `bulk_download_dac1()`.** DAC1 was the one dataset with an API reader and no bulk path.
  OECD publishes the full table as a single zipped CSV at
  `webfs-dcd.oecd.org/files/dotStat/DSD_DAC1/Table1_Data.zip`, 18.7 MB compressed and 205 MB
  expanded, covering 1,042,278 rows across 14 columns. The signature matches
  `bulk_download_dac2a()`: `save_to_path`, `as_iterator`, and `use_raw_cache`. OECD publishes no
  per-year DAC1 files, so the full table is the only bulk option and there is no
  `download_dac1_file()`.
- **DAC1 columns arrive in .Stat form, pairing a code with a label for each dimension**:
  `DONOR`/`Donor`, `PART`/`Part`, `AIDTYPE`/`Aid type`, `FLOWS`/`Fund flows`,
  `AMOUNTTYPE`/`Amount type`, `TIME`/`Year`, plus `Value` and `Flags`. Three label columns
  contain spaces, so reach them with `df["Aid type"]`. This differs from `download_dac1()`, which
  returns preprocessed lowercase names such as `donor_code`. `Flags` is empty throughout the
  current release and reads as `float64` NaN, so treat its dtype as unstable across OECD
  republishes.
- **A DAC1 cache hit costs one HEAD request.** The DAC1 annotation label carries no `-vYYYYMMDD`
  stamp, so revalidation uses the server's `ETag`, the same path DAC2A has taken since 1.8.0.
  Offline, invalidation falls back to the 30-day TTL, and the cached file works.
- **`as_iterator=True` on DAC1 bounds what the caller accumulates and leaves peak memory
  unchanged.** The file is a zipped CSV, which the package reads whole and then slices, matching
  `download_crs_file()`. Row-group streaming applies to the parquet bulk files.
- `save_to_path` writes `table1_data.parquet`, lowercased with spaces replaced by underscores.

## 1.8.0 (2026-08-05)

- **Fixes bulk downloads, which were completely broken.** OECD moved bulk files off
  `stats.oecd.org/wbos/fileview2.aspx?IDFile=<GUID>` to stable addresses at
  `webfs-dcd.oecd.org/files/dotStat/...`, and changed the SDMX dataflow annotations that carry
  those links from `LABEL|<GUID>` to `LABEL|<full URL>` with a `-vYYYYMMDD` label suffix that
  changes on every republish. Every bulk function — `bulk_download_crs`, `download_crs_file`,
  `bulk_download_dac2a`, `bulk_download_multisystem` — built a malformed URL from the old GUID
  scheme and failed. URLs are now resolved directly from the annotation text; there is no ID to
  reconstruct a URL from anymore.
- **Catches, before release, a data-correctness bug the URL migration above would otherwise have
  introduced.** The new OECD URLs are permanently stable (`CRS.parquet` is always the same
  address, unlike the old GUID URLs, which rotated on every republish), so an OECD republish
  became indistinguishable from a cache hit: the package would silently go on serving a
  previously-cached file for up to the 30-day raw-cache TTL, with no signal that the data was now
  a month stale. Fixed by tracking a publication-version token alongside each resolved URL: most
  bulk files carry a `-vYYYYMMDD` stamp in their annotation label, and a change to that stamp now
  forces a refetch. DAC2A's label carries no stamp, so a lightweight HEAD request against the
  resolved URL substitutes its `ETag`/`Last-Modified` for the same purpose — the one user-visible
  consequence being that a DAC2A cache hit is no longer strictly zero-network. If neither check
  can be made (offline, server error, headers absent), invalidation degrades to the existing
  time-based TTL, so cached files still work offline.
- **`CRS.parquet` and `CRS-reduced.parquet` are no longer ZIP archives.** OECD now serves the full
  CRS bulk files (1.18 GB and 296 MB) as bare parquet. The package detects the payload type by
  magic bytes and handles both a zip and a bare parquet response; every other bulk file
  (year-specific CRS, DAC2A, Multisystem) is still a zip.
- **`bulk_download_crs()` now returns snake_case columns (`year`, `donor_code`), while
  `download_crs_file()`, DAC2A and Multisystem still return PascalCase (`Year`, `DonorCode`).**
  This follows directly from the column names OECD ships inside the bare parquet files and is a
  user-visible break for any code that reads columns off `bulk_download_crs()` output — check
  `df.columns` before and after upgrading. See
  [Bulk Downloads](https://github.com/ONEcampaign/oda_reader/blob/main/docs/docs/bulk-downloads.md#bulk_download_crs-uses-different-column-casing-than-everything-else)
  for the full comparison.
- Bulk downloads now send browser-like headers (`User-Agent`, `Accept`, `Sec-Fetch-*`, `sec-ch-ua`).
  The new file host sits behind a Cloudflare challenge that returns 403 to default Python client
  headers.
- Adds recovery for a resolved bulk-download URL going dead between resolution and fetch — a
  retired dataflow version, or OECD renaming or removing a file. This is narrower than it sounds:
  routine republishing under a file's now-stable URL never reaches this path at all, since the
  version-token check above already forces a refetch before any request is made. On a 404 or 403
  with the originating dataflow available, the package re-resolves the URL — and its version
  token — with the 7-day annotation cache bypassed, and retries the download once.
- Fixes `download_crs_file(year, as_iterator=True)` and the other delimited (csv/txt) bulk files,
  which previously raised `ValueError: Streaming not supported for csv/txt files`. This yields row
  slices of a whole-file parse rather than a true streaming parse, deliberately: pandas'
  per-chunk dtype inference silently corrupted values on real 2024 CRS data (a leading zero
  dropped from `Interest1` when one chunk of that column looked purely numeric in isolation).
  `as_iterator` bounds what the caller accumulates, not the cost of the read.
- Fixes a zip-slip vulnerability in bulk-file extraction: zip member names were joined to the
  destination directory unsanitized, allowing a malicious archive to write outside it, and an
  absolute member name discarded the destination entirely rather than escaping it. Pre-existing,
  not introduced by the URL migration above.
- Zip extraction into `save_to_path` now preserves each member's directory structure instead of
  flattening every member to its basename, and two members that resolve to the same destination
  path — including two names that differ only by case, on a case-insensitive filesystem such as
  macOS APFS or Windows NTFS — now raise `ValueError` instead of one silently overwriting the
  other.
- Fixes a redirect-based host-allowlist bypass: bulk downloads and the general HTTP helpers used
  to follow redirects transparently, so a 3xx from an allowlisted host could carry the request
  off-host without the allowlist ever seeing the new target. Redirects are no longer followed
  blindly — each hop is re-validated (the `.oecd.org` allowlist for bulk downloads, same-origin
  for the general HTTP helpers), capped at 5 hops.
- Fixes corrupt cached bulk payloads surfacing during lazy iteration: corruption discovered mid-
  iteration (a bad zip member CRC, a malformed row group) now evicts the cached file, so the next
  call re-fetches instead of failing identically forever.
- Files written via `save_to_path` — both zip members and the bare-parquet CRS files — are now
  written atomically (a temp sibling file, then an atomic replace), so an interrupted or failed
  write no longer leaves a truncated file where a good one previously existed.
- Adds request timeouts to bulk downloads (10s connect / 60s read per attempt) where there
  previously were none, and bounded retry (3 retries, 1s/2s/4s backoff) on a 403, a truncated
  transfer, or a transient transport error (timeout, connection error, chunked-encoding error).
  Truncation is detected by comparing bytes actually written against the response's
  `Content-Length` header — the dominant real-world corruption mode for a large streamed download
  — and the check is skipped (not treated as a failure) when that header is absent or the response
  is content-encoded, where the comparison can't be made honestly; this catches accidental
  truncation, not tampering. A 404 and other permanent errors fail fast instead of burning the
  retry budget.
- **Deprecates `get_bulk_file_id`, which now always raises `RuntimeError`** pointing at
  `get_bulk_file_url` — the annotations it parsed no longer exist. The per-source equivalents
  (`get_full_crs_parquet_id`, `get_reduced_crs_parquet_id`, `get_year_crs_zip_id`,
  `get_full_dac2a_parquet_id`, `get_full_multisystem_id`) instead emit a `DeprecationWarning` and
  return a full URL rather than raising, since existing two-step caller code (an ID obtained here,
  then passed to `bulk_download_parquet`) can keep working unchanged. `bulk_download_parquet` now
  takes `url` in the position the deprecated `file_id` used to occupy; `file_id` still works but
  warns. `BULK_DOWNLOAD_URL` is retired — there's no longer a fixed prefix to combine with a file
  ID. The bulk file cache is invalidated by this release (cache keys are now a hash of the new
  URLs, not the old ones).

## 1.7.0 (2026-07-28)

- Adds `oda_reader.codelists`, a new public surface for fetching the OECD DAC area codelists
  (providers and recipients) directly, without going through a bulk download. Import it
  explicitly — `from oda_reader.codelists import fetch_codelists` — since `oda_reader.codelists`
  is not re-exported from `oda_reader`.
  `fetch_codelists()` returns a `CodelistSnapshot` whose `frame` has one row per
  `(codelist_id, code, activation_date)`; `parse_codelists()` builds the same snapshot from bytes
  already in hand, with no network access, so a pipeline's own stored payloads keep working when
  the OECD page breaks. Five typed exceptions (`CodelistError` and its four subclasses) are
  importable from `oda_reader` directly. Only codelists `"5"` (providers) and `"13"` (recipients)
  are supported; see the [Codelists docs](https://github.com/ONEcampaign/oda_reader/blob/main/docs/docs/codelists.md)
  for the row grain and the reconcile workflow, and the
  [Codelists Reference](https://github.com/ONEcampaign/oda_reader/blob/v1.7.0/docs/docs/codelists-reference.md)
  for the frame contract and the exception hierarchy.
  **Documented-provisional** until the earlier of a future `1.x` release or **2026-12-31**:
  breaking changes to the frame's shape are still possible during this window and will be
  announced here rather than held to the usual deprecation cadence.
- Adds `reconcile()` to `oda_reader.codelists`, a pure function that merges a fresh
  `CodelistSnapshot` into a previous codelist table and returns a `Reconciliation`. It never
  deletes a row. A code OECD stops listing comes back with
  `presence="retired"` and its last known values intact, instead of vanishing the moment a
  `CREATE OR REPLACE` runs — the only way to lose a code is to not pass `previous`. Retirement is
  scoped to the codelists actually requested, a code that reappears is a change rather than a new
  addition, and `previous` is coerced to the frame's contract dtypes on entry so a DuckDB
  `.df()` result works without manual casting. `Reconciliation.table`, `.added`, `.retired` and
  `.changed` are documented in the [Codelists docs](https://github.com/ONEcampaign/oda_reader/blob/v1.7.0/docs/docs/codelists-reference.md#reconcile).
  `reconcile` supports the area contract only; it raises `CodelistValidationError` on a
  category- or agency-contract snapshot rather than silently mis-keying it.
- Adds `fetch_code_categories()` / `parse_code_categories()` to `oda_reader.codelists`, the
  category contract: the same live-fetch/no-network-escape-hatch pair as `fetch_codelists` /
  `parse_codelists`, over the 23 flat non-area OECD DAC codelists (purpose codes, channels of
  delivery, markers, and the rest — everything except Provider, Recipient, and Provider agency,
  which is a different entity keyed additionally on `donor_code` and has its own contract, below).
  Returns the same `CodelistSnapshot` type with an eleven-column frame keyed on
  `(codelist_id, code, activation_date, crs, tossd)` — one row per reporting standard, because
  four of these codelists (Purpose code, Channel of delivery, Type of finance, Co-operation
  modality) carry the same code with a different meaning under CRS versus TOSSD reporting.
  `codelist_ids` has no default, unlike `fetch_codelists` — there's no sensible default across 23
  codelists, and defaulting to all of them would make a ~900 KB fetch the accidental behaviour of
  a bare call. See the [category contract docs](https://github.com/ONEcampaign/oda_reader/blob/v1.7.0/docs/docs/codelists-reference.md#category-codelists)
  for the frame contract, the five-column key, `parent_code` (the CRS sector hierarchy) and
  `dac_reference` (opaque provenance text, not a controlled vocabulary). Ships under the same
  **documented-provisional** window as the area contract.
- Adds `fetch_provider_agencies()` / `parse_provider_agencies()`, covering codelist `"16"`
  (Provider agency) — the last OECD codelist the package didn't reach. Its frame has twelve
  columns, one row per `(codelist_id, donor_code, code, activation_date)`. **`donor_code` is part
  of the key because an agency code is only meaningful within its donor**: code `1` is the Federal
  Ministry of Finance under one donor and the Ministry of Foreign Affairs under another, and 99 of
  the 110 distinct codes carry more than one label across donors — code `1` alone carries 185.
  Joining agency rows on `code` alone silently merges unrelated agencies; join on `donor_code` and
  `code` together. Beyond the code-to-name map that `download_crs` already returns inline, the
  frame carries `agency_type_code`/`agency_type`, `acronym` and `used_in_cpa`. Agency rows carry no
  activation date today, so that column is present but empty. `fetch_provider_agencies` takes no
  `codelist_ids` argument — there is exactly one legal value — and `SUPPORTED_AGENCY_IDS` is
  exported alongside its two siblings. `reconcile()` still accepts area snapshots only, and now
  rejects an agency snapshot with a message naming the contract. Ships under the same
  **documented-provisional** window as the other two contracts.
- `CodelistSnapshot` gains a required `contract` field — `"area"`, `"category"` or `"agency"` —
  recording which fetch/parse pair built it, so code that receives a snapshot second-hand can tell
  the three apart without inspecting `frame.columns`. `reconcile()` checks `contract` first and
  keeps the column-tuple comparison as a second check, for a snapshot rebuilt by hand from stored
  `raw` where the two can disagree. Code that constructs a `CodelistSnapshot` directly must now
  pass `contract=`.
- `parse_codelists()`, `parse_code_categories()` and `parse_provider_agencies()` now reject an
  empty `raw` mapping with `CodelistValidationError` instead of returning a valid-looking snapshot
  with zero rows. A replay whose stored payload was missing or unreadable used to succeed silently,
  covering zero codelists — and since retirement is scoped to the codelists in the snapshot,
  `reconcile()` then reported `is_unchanged` on a run that had read nothing at all. A single
  codelist returning zero rows was already rejected; this closes the same hole one level up.
- Label selection now prefers a narrative entry explicitly tagged `en` (either `xml:lang` or
  `_xml:lang`, case-insensitively, including regional forms like `en-GB`) over the untagged-means-
  English heuristic, falling back to that heuristic for the shape OECD publishes today. Previously
  an explicitly tagged English entry was skipped as "not untagged" and the French text was returned
  in its place. No shipped label changes — no OECD row currently tags its English narrative — but
  the contract no longer depends on that staying true.
- Fixes `codelist_ids` validation on both `fetch_codelists` and `fetch_code_categories`: a bare
  string (e.g. `codelist_ids="10"`) used to be iterated character-by-character, silently
  requesting codelists `"1"` and `"0"` instead of `"10"` — wrong data with no error raised. A bare
  string is now rejected with `CodelistValidationError` before any request is made. A non-string id
  (e.g. `10` instead of `"10"`) now raises with a message telling you to pass it as a string,
  instead of a bare "unsupported" error. `codelist_ids=["16"]` is now rejected by name on both
  functions, pointing at `fetch_provider_agencies` / `parse_provider_agencies` — on
  `fetch_codelists` it previously fell through to the bare "unsupported" message, and on
  `fetch_code_categories` it reported `"16"` as out of scope entirely, which is no longer true.
- `SUPPORTED_CODELIST_IDS`, `SUPPORTED_CATEGORY_IDS`, `SUPPORTED_AGENCY_IDS`, `STATUS_DOMAIN`,
  `PRESENCE_DOMAIN` and `LINEAGE_COLUMNS` are now public exports of `oda_reader.codelists`, so a
  pipeline can validate ids or reconciliation columns against the same constants the library uses
  internally instead of hardcoding them.
- Every supported codelist id is now named, not just numbered. Public docstrings and the
  [Codelists docs](https://github.com/ONEcampaign/oda_reader/blob/v1.7.0/docs/docs/codelists-reference.md#fetch_code_categories)
  list all 23 category ids by OECD's own dropdown label, the area contract's `"5"` (Provider) and
  `"13"` (Recipient) are named explicitly, and the
  [Codelist ID Reference](https://github.com/ONEcampaign/oda_reader/blob/main/docs/docs/codelist-ids.md)
  maps every id to the contract that covers it. With the agency contract added, every OECD codelist
  except `"0"` ("All codes list", which returns all 26 blocks in one response) is now reachable.
- Refreshes the committed DAC area-code mappings (`dac1_codes_area.json`, `dac2_codes_area.json`)
  from the live OECD codelist app. The previous source — `stats.oecd.org` FileView GUID URLs, parsed
  by positional XML index — now returns 404, so it is replaced by
  `scripts/data_maintenance/refresh_dac_codelists.py`, which performs the same ASPX handshake the
  `codelists` package uses and merges additively into the committed crosswalks: codes the live app
  no longer serves are preserved, and the live value wins on a conflict. **This changes translated
  output**: DAC1 gains 25 codes (416 → 441), DAC2a gains 13 (430 → 443), and donor `918` (EU
  Institutions) now maps to `4EU001` rather than `4EU003`, so `download_dac1` and `download_dac2a`
  callers using the `.stat` schema will see the new code. A weekly `codelist-drift` workflow opens a
  PR when the committed mappings fall out of date with the live source.
- Adds `--audit` to `scripts/data_maintenance/refresh_dac_codelists.py`, which prints the
  withdrawn-record conflict/orphan/new-candidate findings behind the committed area-code mappings
  and writes nothing; mutually exclusive with `--write`.
- Adds `download_cpa()` for the OECD Country Programmable Aid (CPA) dataset
  (`DSD_CPA@DF_CRS_CPA`), sourced directly from the OECD SDMX API. CPA reuses the CRS filter
  and `.stat` schema; `get_available_filters("cpa")` is supported. Per-year bulk download is
  deferred because the OECD bulk files are currently malformed (tracked in
  [#39](https://github.com/ONEcampaign/oda_reader/issues/39)).
- Project maintenance: adopted the [`bblocks-projects`](https://github.com/ONEcampaign/bblocks-projects)
  template standard so the repo is now managed (`bblocks-projects update` / `doctor` work via
  `.copier-answers.yml`). Adds the `ty` type checker (enforced in CI and pre-commit) and full
  public-API type annotations, expands ruff rules (annotations, perflint, eradicate), refreshes
  pre-commit hooks (codespell, actionlint, mdformat, ty), and adds a `py.typed` marker so type
  information ships with the wheel.
- **Minimum supported Python is now 3.11** (was 3.10). Python 3.10 reaches end-of-life in
  October 2026.
- CI release now uses PyPI trusted publishing (OIDC) instead of an API token.
- **Minimum supported `pyarrow` is now 23.0.1** (was 14.0.0), clearing GHSA-6r8h-32rm-w2gh — a
  potential use-after-free when reading an IPC file with pre-buffering, which affects every
  release from 15.0.0 up to 23.0.1. Raising the floor rather than only re-locking means an install
  of `oda_reader` can no longer resolve a vulnerable `pyarrow`. `pyarrow` 23 requires Python 3.10+,
  which the package's own 3.11 floor already satisfies.
- Bumps three transitive dependencies past published advisories and pins their floors in
  `constraint-dependencies` so a future re-lock cannot regress: `urllib3` to 2.7.0 (decompression-
  bomb safeguards bypassed in parts of the streaming API; sensitive headers forwarded across
  origins in proxied low-level redirects), `idna` to 3.15+ (crafted inputs bypassing the
  CVE-2024-3651 fix), and `pymdown-extensions` to 11.0.0+ (two `b64`/`snippets` path traversals
  allowing reads outside `base_path`). Only `pymdown-extensions` is a docs-group dependency; it
  does not reach the installed package.

## 1.6.0 (2026-04-28)

- Adds `use_raw_cache=False` to `bulk_download_crs`, `download_crs_file`, `bulk_download_dac2a`
  and `bulk_download_multisystem` for the cases where you want to bypass the bulk cache and
  re-download fresh on every call. Caching remains on by default.
- Adds a typed `BulkPayloadCorruptError` (importable from `oda_reader`) for the rare case
  where a freshly downloaded zip arrives corrupt. The corrupt entry is removed before the
  exception is raised, so the next call cleanly re-downloads. The error message tells you
  what to do next.
- Strengthens corruption detection by validating freshly downloaded zips end-to-end (full
  member CRC check), not just the central directory. Cached files are trusted on hit so
  this doesn't slow normal use.
- The bulk cache now self-maintains: it keeps the two most recent downloads per dataset
  and evicts older ones, and sweeps stale temp files left behind by interrupted downloads
  (older than 24h) on startup. No more manually clearing the cache directory to free space.
- Temp-file naming now includes the hostname alongside the PID, preventing collisions when
  the cache directory lives on a shared / NFS mount used by multiple machines.
- `clear_cache`, `set_cache_dir`, `enable_cache` and `disable_cache` now emit a
  `DeprecationWarning` for users who also import `oda_data`, pointing at the umbrella
  `oda_data.cache.*` API. Standalone `oda_reader` users see no warning. The shims continue
  to work through the `1.x` series and will be removed in `2.0`.
- Cache directory is now versioned by the installed package version (via `importlib.metadata`) rather than a hardcoded string, so upgrades automatically invalidate old caches that may contain partial or corrupt downloads from prior versions.
- Bulk-download cache writes are now atomic: downloads stream into a sibling temp file and are only renamed over the destination on success, so partial downloads no longer pollute the cache on interruption or error.
- On `BadZipFile`, the corrupt cached archive is removed so the next call cleanly re-downloads instead of looping on the same poisoned entry.
- Cached archives are validated with `zipfile.is_zipfile` before reuse; a corrupt entry is removed and re-downloaded transparently.

## 1.5.1 (2026-04-15)

- Adds support for Deflate64-compressed ZIP files in bulk downloads. The OECD switched the full CRS bulk file to Deflate64 compression, which Python's standard library does not support. This release patches `zipfile` at runtime using the `inflate64` library to handle Deflate64 transparently.
- Adds `inflate64` as a dependency.

## 1.5.0 (2026-04-09)

- Replaces blind version-decrement fallback with authoritative SDMX metadata endpoint lookup for all datasets.
- Adds `clear_version_cache()` to the public API for forcing fresh version discovery mid-session.

## 1.4.3 (2026-04-09)

- Fixes DAC1 query filter dimension order to match the current DSD schema, which added SECTOR at position 2.
- Bumps DAC1 dataflow version from 1.7 to 1.8.

## 1.4.2 (2026-01-23)

- Updates DAC1 dataflow version from 1.5 to 1.7.
- Updates DAC2a dataflow version from 1.6 to 1.4.

## 1.4.1 (2025-12-19)

- Extends bulk download auto-detection to support `.csv` files in addition to `.txt` files.

## 1.4.0 (2025-12-19)

- Adds `bulk_download_dac2a()` function for bulk downloading the full DAC2A dataset.
- Auto-detects file types (parquet or txt) in bulk downloads, removing the need for the `is_txt` parameter.
- Auto-detects CSV delimiters (comma, pipe, tab, semicolon) when reading txt files from bulk downloads.
- Deprecates the `is_txt` parameter in `bulk_download_parquet()`. The parameter is still accepted for backward compatibility but emits a deprecation warning and will be removed in a future major release.
- Adds pytest and pytest-mock to dev dependencies for improved testing support.

## 1.3.5 (2025-12-19)

- Fixes `_get_dataflow_version()` to gracefully handle URLs without a version pattern instead of crashing.

## 1.3.4 (2025-12-19)

- Improves robustness of dataflow version fallback logic. The API error detection now checks response content regardless of HTTP status code, handling cases where error messages like "Could not find Dataflow" are returned with various status codes.

## 1.3.3 (2025-12-19)

- Reverts DAC1 dataflow version from 1.6 to 1.5 to ensure compatibility with published data.

## 1.3.2 (2025-12-19)

- Updates bulk file dataflow version to 1.6 to match OECD's latest schema.

## 1.3.1 (2025-06-27)

- Improves cache management for very large files. Introduces tests and improved documentation

## 1.3.0 (2025-06-16)

- Improves cache management.

## 1.2.2 (2025-06-16)

- Fixes a bug with AidData where passing None for end year would raise
  a type error.

## 1.2.1 (2025-06-10)

- Introduces rate limiting (20 requests per minute).This is to better manage the OECD's aggressive rate throttling (20 requests per minute).

## 1.2.0 (2025-06-05)

- Introduces importer tools for the AidData's Global Chinese development finance dataset.
- Introduces functionality to stream bulk files to avoid loading too much data to memory

## 1.1.5 (2025-05-15)

- The OECD has unexpectedly (and quietly) changed the naming convention
  for the bulk Multisystem data. This is a small fix to address that.

## 1.1.4 (2025-04-22)

- fix small cache bug

## 1.1.3 (2025-04-22)

- Small caching improvements

## 1.1.2 (2025-04-22)

- Extends caching to bulk downloaded files.
- Other minor tweaks to how caching works.

## 1.1.1 (2025-04-16)

- Manages an issue created by the OECD when they are about to release new data. In that case
  certain dataflows return `NoRecordsFound`, even though the query is valid for lower dataflows.
  This version of `oda_reader` defends against that.

## 1.1.0 (2025-04-9)

- Introduces configurable and persistent caching via `joblib`. By default, the reader
  will keep a cache on disk (up to 1GB, for up to 7 days). This is to better manage the
  OECD's aggressive rate throttling (20 requests per minute). Entries older than 7
  days are automatically cleared and `clear_cache` can be used to manually clear it.

## 1.0.6 (2025-02-15)

- Improves warnings for duplicates on the multisystem dataset

## 1.0.5 (2025-02-15)

- Improves automatic handling of dataflows.

## 1.0.4 (2025-02-15)

- Improves automatic handling of DE CRS data.

## 1.0.3 (2025-02-15)

- Improves automatic handling of DE CRS data.

## 1.0.2 (2025-01-06)

- Improves automatic handling of dataflows when a dataflow exists but has no data.

## 1.0.1 (2025-01-06)

- Improves automatic handling of dataflows

## 1.0.0 (2024-10-06)

- Major release marking version 1.0.0.
- Adds API support for the CRS and Multisystem datasets.
- Adds support for bulk downloading of the CRS and Multisystem datasets in parquet format.
- Improves filtering options for all datasets (DAC1, DAC2a, CRS, Multisystem).
- Enhanced performance and stability for large dataset queries and downloads.
- General codebase improvements and documentation updates.

## 0.2.3 (2024-09-16)

- Fixes an error returned when making an API call to DAC1 without specifying the dataflow version.
- An option to specify the dataflow version is now provided
- This release pins dac1 dataflow to 1.2

## 0.2.2 (2024-06-28)

- The schema provided by the OECD identifies the EU institutions under a code with no data. This update matches the right new code to the old 918.
- The schema provided by the OECD does not correctly identify the donor code for DAC EU countries + EU Institutions. This update correctly matches it.

## 0.2.1 (2024-05-05)

- Allows for direct imports of `download_dac1`, `download_dac2a` and `QueryBuilder` as
  `from oda_reader import download_dac1, download_dac2a, QueryBuilder`.

## 0.2.0 (2024-05-05)

- Fixes a bug with `download_dac2a` which meant filters were not applied properly
  and the wrong schema (dac1) was loaded.
- Added a new method to the query builder to generate a dac2a filter expression.

## 0.1.0 (2024-05-05)

- Initial release. It includes a basic implementation of an API call for DAC1 and DAC2.
- This release includes tools to translate the API response into the old .Stat schema.
