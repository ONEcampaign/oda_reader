---
description: Install ODA Reader with uv or pip, download a year of DAC1 data, filter it by donor, and fetch DAC2a.
---

# Getting Started with ODA Reader

ODA Reader provides simple Python functions to download OECD DAC data. This page walks you through installation and your first queries.

## Installation

Add ODA Reader to a uv project. `uv add` runs inside a project, so run `uv init` first in a new folder:

```bash
uv add oda-reader
```

Or with pip:

```bash
pip install oda-reader
```

ODA Reader and its dependencies (pandas, requests, pyarrow, etc.) are now installed.

## First query

Let's download aggregate ODA data from DAC1 for a single year:

```python
from oda_reader import download_dac1

# Download all available DAC1 data for 2022
data = download_dac1(start_year=2022, end_year=2022)

print(f"Downloaded {len(data)} rows")
print(data.head(3))
```

**Output:**

```
Downloaded 40119 rows
   donor_code   donor_name  aidtype_code                               aid_type  flows_code          fund_flows amounttype_code     amount_type sector_code     sector_name  year      value  base_period  unit_multiplier
0       20000  DAC Members             5             Official and private flows        1140  Disbursements, net               A  Current prices        <NA>  Not applicable  2022  510041.33         <NA>                6
1       20000  DAC Members          1010  Official Development Assistance (ODA)        1140  Disbursements, net               A  Current prices        <NA>  Not applicable  2022  240675.09         <NA>                6
2       20000  DAC Members          1015                          Bilateral ODA        1140  Disbursements, net               A  Current prices        <NA>  Not applicable  2022   190247.3         <NA>                6
```

The function returns a pandas DataFrame with columns for donor, measure type, flow type, amount, and more. By default, ODA Reader:

- Preprocesses column names to be machine-readable
- Converts to OECD.Stat schema codes for compatibility
- Caches results for fast repeated queries

## Filtering your query

You can filter downloads to specific dimensions. Let's get data for just the USA and UK:

```python
from oda_reader import download_dac1

# Filter for specific donors
data = download_dac1(
    start_year=2022,
    end_year=2022,
    filters={"donor": ["USA", "GBR"]}
)

print(f"Downloaded {len(data)} rows for USA and GBR")
print(sorted(data['donor_name'].unique()))
```

**Output:**

```
Downloaded 1851 rows for USA and GBR
['United Kingdom', 'United States']
```

Filters use a dictionary where keys are dimension names and values are codes (single value or list). This pattern works across all datasets.

## Download DAC2a data

DAC2a contains bilateral flows by recipient. Let's download data for specific recipients:

```python
from oda_reader import download_dac2a

# Download DAC2a data for Nigeria and Kenya
data = download_dac2a(
    start_year=2022,
    end_year=2022,
    filters={"recipient": ["NGA", "KEN"]}
)

print(f"Downloaded {len(data)} rows")
print(f"Recipients: {sorted(data['recipient_name'].unique())}")
```

**Output:**

```
Downloaded 3724 rows
Recipients: ['Kenya', 'Nigeria']
```

DAC2a includes recipient countries as a dimension, making it ideal for analyzing who receives aid from whom.

## What just happened?

When you ran these examples:

1. **ODA Reader constructed SDMX API queries**: You didn't need to know the complex API syntax
1. **Results were cached**: Run the same query again and it's instant
1. **Rate limiting was applied**: Automatic pauses prevent you from hitting API limits
1. **Schema translation happened**: Codes were converted to .Stat format for compatibility

## Cache

ODA Reader caches API responses, processed DataFrames, and bulk files in a per-user directory, so repeated queries read from disk. `get_cache_dir()` returns the path, which ends in `v1/oda-reader/<version>`, so each package version has its own cache. To move the cache, set `ODA_READER_CACHE_DIR` before importing `oda_reader` or call `set_cache_dir(path)`. `clear_cache()` empties the cache. An API query is sent again once the OECD publishes a new version of the dataset or loads new data, which ODA Reader checks once a day, or when its cached answer is seven days old. `clear_version_cache()` makes the next query check at once. ODA Reader asks the OECD for versions and bulk files at addresses that change every hour, so the OECD's caches do not return an old answer. For CRS, CPA, and Multisystem queries that end in a year or have no end, the address of the data changes when the OECD loads data again, so the new data is read once the daily check sees the load. If the OECD still returns data from before the load, ODA Reader returns it with a warning and keeps it in neither cache. A query whose end is a date string, or one that uses API version 2, keeps the OECD's cached copy for up to 30 days, and ODA Reader recognises an old copy after a load. It is unknown whether the OECD can announce a load before it serves the new rows. With `offline=True`, a bulk reader makes no network request. It reads from the cache, or raises `BulkFileNotCachedError` if the file is not cached. All of these names import from `oda_reader`.

## Next steps

Now that you've downloaded your first datasets, explore:

- **[Datasets Overview](datasets.md)**: Learn about all 7 available datasets and when to use each
- **[Filtering Data](filtering.md)**: Discover available filters and build complex queries
- **[Bulk Downloads](bulk-downloads.md)**: Download full datasets efficiently for large-scale analysis

## Troubleshooting

**Query is slow**: First-time queries can take 10-30 seconds as ODA Reader fetches from OECD's API. Subsequent identical queries are instant due to caching.

**Rate limit errors**: By default, ODA Reader limits requests to 20 per 60 seconds. This should prevent rate limit errors. If you see them, your cache might have been cleared. Wait and retry.
