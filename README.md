[![PyPI version](https://img.shields.io/pypi/v/oda-reader?label=PyPI%20-%20version)](https://pypi.org/project/oda-reader/)
[![Anaconda version](https://img.shields.io/conda/vn/conda-forge/oda-reader?label=conda%20-%20version)](https://anaconda.org/channels/conda-forge/packages/oda-reader)
![PyPI monthly downloads](https://img.shields.io/pypi/dm/oda-reader?label=PyPI%20downloads)
![Anaconda monthly downloads](https://img.shields.io/conda/dn/conda-forge/oda-reader?label=conda%20downloads)
[![Code style: black](https://img.shields.io/badge/code%20style-black-000000.svg)](https://github.com/psf/black)

# ODA Reader

The OECD DAC Data Importer

**ODA Reader** is a Python package that simplifies access to the **OECD DAC data**, leveraging
the **OECD data explorer API** and bulk downloads.

It allows for easy, programmatic access to OECD DAC data in python. It is designed for policy
analysts, data analysts, researchers and students who need easy and programmatic access to
OECD DAC data.

This documentation will walk you through how to set up and use ODA Reader.

ODA Reader is a project created and maintained by The ONE Campaign.

## Table of Contents

1. [Getting Started](#getting-started)
1. [Features](#features)
1. [Installation](#installation)
1. [DAC1](#downloading-dac1-data)
1. [DAC2a](#downloading-dac2a-data)
1. [DAC2b](#downloading-dac2b-data)
1. [CRS](#downloading-crs-data)
1. [CPA](#downloading-cpa-data)
1. [Multisystem](#downloading-multisystem-data)
1. [Querying bulk files in place](#querying-bulk-files-in-place)
1. [Using filters](#using-filters)
1. [Rate limiting](#rate-limiting)
1. [Contribute](#contributing-to-oda-reader)

## Getting Started

**ODA Reader** provides a seamless way to access, download, and process data on Official Development Assistance (ODA)
and Other Official Flows (OOFs) directly from the OECD API.

## Features

- **Data Download Tools**: Easily download data from DAC1, DAC2a, DAC2b, the CRS and other datasets.
- **Query Builder**: Construct complex SDMX API queries easily using `QueryBuilder`.
- **Bulk download** microdata from the CRS, the Multisystem dataset, and other datasets.
- **Schema Translation**: Translate OECD data to `.stat` schema for easier integration.
- **Multi-version Support**: Access multiple versions of dataflows (CRS, DAC1, DAC2, etc.).
- **Rate Limiting**: API calls automatically pause when the limit (20 requests per minute by default) is reached.

## Installation

The ODA Reader can be installed directly from the Python Package Index (PyPI) using `pip` or from Anaconda.org using `conda`.

To install using `pip`:

```bash
pip install oda-reader
```

To install using `conda`:

```bash
conda install oda-reader
```

## Basic Usage

### Downloading DAC1 Data

The `download_dac1()` function allows you to download DAC1 data from the data-explorer API.
It accepts a few different arguments:

- `start_year`: An integer like `2018`, specifying the starting year for the data.
  This parameter is optional - if not provided, the starting date for the dataset is used.
- `end_year`: An integer like `2022`, specifying the end year for the data.
  This parameter is optional - if not provided, the returned data goes up to the most recent year.
- `filters`: An optional dictionary containing additional filters to include in the API call.
  See the [Using filters](#using-filters) section for more details.
- `pre_process`: A boolean to specify if light cleaning of the data should be performed.
  If true, columns will be renamed to unique, machine readable names, and empty columns will be removed
- `dotstat_codes`: A boolean to specify if the API response should be translated to the dotstat schema.
  For this to work, `pre_process` must be true.
- `dataflow_version`: The dataflow version to read. Defaults to the latest version with data.
  Pass a version string to pin it. The query key is built from that version's data structure.

This basic example will get all available data (all donors, all indicators, etc) from 2018 to 2022:

```python
from oda_reader import download_dac1

dac1_data = download_dac1(start_year=2018, end_year=2022)
```

You can also use filters to, for example, only get data for specific donors (here France and the United States):

```python
from oda_reader import download_dac1

dac1_data = download_dac1(
  start_year=2018, end_year=2022, filters={"donor": ["FRA","USA"]}
)
```

The filtering can get quite specific. For example, the following
query gets the total grant equivalents of loans from France in 2022 in national currency (current prices)

```python
from oda_reader import download_dac1

dac1_data = download_dac1(
  start_year=2022,
  end_year=2022,
  filters={
    "donor": "FRA",
    "measure": "11017",
    "flow_type": "1160",
    "unit_measure": "XDC",
    "price_base": "V",
  },
)
```

By default, ODA Reader performs basic preprocessing of the returned data, and it converts the response to the OECD.Stat schema. These options can be turned off to get the data exactly as returned by the API.

```python
from oda_reader import download_dac1

dac1_data = download_dac1(pre_process=False, dotstat_codes=False)
```

Pre-processing converts column names to distinct machine-readable names, and it sets the right data types for further analysis with Pandas. The data can also be pre-processed without translating to the OECD.Stat schema.

```python
from oda_reader import download_dac1

dac1_data = download_dac1(pre_process=True, dotstat_codes=False)
```

#### Bulk downloading DAC1 data

In many situations, downloading the full DAC1 dataset may be the most efficient way to conduct analysis. For those cases, ODA Reader provides tools for getting the bulk download file provided by the OECD. OECD publishes the entire DAC1 table as one zipped CSV, 18.7 MB compressed and 1,042,278 rows.

The `bulk_download_dac1()` function allows you to download the full DAC1 data. Saving it to disk converts it to parquet.

It accepts a few different arguments:

- `save_to_path`: A string or `Path` object specifying a folder where the parquet file should be
  saved. If not provided, `bulk_download_dac1` will return a Pandas DataFrame.
- `as_iterator`: If `True` the function yields `DataFrame` chunks one at a time. DAC1 is a zipped
  CSV, so this reads the whole file first and hands it back in slices. Peak memory during the
  read matches the non-iterator call. Only what you accumulate afterward is bounded.
- `use_raw_cache`: A boolean which defaults to `True`. Set to `False` to skip the on-disk cache
  and always download fresh.

**Note** that DAC1's columns pair a code with a label for each dimension (`DONOR`/`Donor`,
`PART`/`Part`, `AIDTYPE`/`Aid type`, `FLOWS`/`Fund flows`, `AMOUNTTYPE`/`Amount type`,
`TIME`/`Year`, plus `Value` and `Flags`). Three of the label columns contain spaces, so access
them by string index: `dac1_data["Aid type"]`. See
[Bulk Downloads](https://github.com/ONEcampaign/oda_reader/blob/main/docs/docs/bulk-downloads.md#dac1-bulk-download)
in the docs for the full column list and the `Flags` dtype caveat.

To save the full parquet file to `example-folder` (saved as `table1_data.parquet`):

```python
from oda_reader import bulk_download_dac1

bulk_download_dac1(save_to_path="./example-folder/")
```

To process the data iteratively:

```python
from oda_reader import bulk_download_dac1

for chunk in bulk_download_dac1(as_iterator=True):
    # process each chunk here
    ...
```

To keep the full file in memory as a Pandas DataFrame:

```python
from oda_reader import bulk_download_dac1

dac1_data = bulk_download_dac1()
```

### Downloading DAC2a Data

The `download_dac2a()` function allows you to download DAC2a data from the data-explorer API.
It accepts a few different arguments:

- `start_year`: An integer like `2018`, specifying the starting year for the data.
  This parameter is optional - if not provided, the starting date for the dataset is used.
- `end_year`: An integer like `2022`, specifying the end year for the data.
  This parameter is optional - if not provided, the returned data goes up to the most recent year.
- `filters`: An optional dictionary containing additional filters to include in the API call.
  See the [Using filters](#using-filters) section for more details.
- `pre_process`: A boolean to specify if light cleaning of the data should be performed.
  If true, columns will be renamed to unique, machine readable names, and empty columns will be removed
- `dotstat_codes`: A boolean to specify if the API response should be translated to the dotstat schema.
  For this to work, `pre_process` must be true.
- `dataflow_version`: The dataflow version to read. Defaults to the latest version with data.
  Pass a version string to pin it. The query key is built from that version's data structure.

This basic example will get all available data (all donors, all recipients, indicators, etc) from 2018 to 2022:

```python
from oda_reader import download_dac2a

dac2_data = download_dac2a(start_year=2018, end_year=2022)
```

You can also use filters to, for example, only get data for specific recipients:

```python
from oda_reader import download_dac2a

dac2_data = download_dac2a(
  start_year=2018, end_year=2022, filters={"recipient": ["TGO", "NGA"]}
)
```

The filtering can get quite specific. For example, the following
query gets the imputed multilateral aid from the UK to Guatemala and China in 2022 in constant prices.

```python
from oda_reader import download_dac2a

dac2_data = download_dac2a(
  start_year=2022,
  end_year=2022,
  filters={
    "donor": "GBR",
    "recipient": ["GTM","CHN"],
    "measure": "106",
    "price_base": "Q",
  },
)
```

By default, ODA Reader performs basic preprocessing of the returned data, and it converts the response to the OECD.Stat schema. These options can be turned off to get the data exactly as returned by the API.

```python
from oda_reader import download_dac2a

dac2_data = download_dac2a(pre_process=False, dotstat_codes=False)
```

Pre-processing converts column names to distinct machine-readable names, and it sets the right data types for further analysis with Pandas. The data can also be pre-processed without translating to the OECD.Stat schema.

```python
from oda_reader import download_dac2a

dac2_data = download_dac2a(pre_process=True, dotstat_codes=False)
```

### Downloading DAC2b Data

The `download_dac2b()` function allows you to download DAC2b data (Other Official Flows and export
credits) from the data-explorer API. DAC2b shares DAC2a's dimensions and filters (donor,
recipient, measure, unit_measure, price_base). Its `measure` codes are OOF and export-credit
aggregates, not ODA measures, and the API returns them in its own numbering (`2204`, `2292`, ...).
On the default path, `download_dac2b()` converts the returned `aidtype_code` to .Stat numbering
(`204`, `292`, ...); filters still take the API code, since filters are sent before conversion.
See the [measure code table](https://github.com/ONEcampaign/oda_reader/blob/main/docs/docs/datasets.md#dac2b-other-official-flows-and-export-credits)
in the docs for the full list. It accepts the same arguments as `download_dac2a()`:

- `start_year`: An integer like `2018`, specifying the starting year for the data.
  This parameter is optional - if not provided, the starting date for the dataset is used.
- `end_year`: An integer like `2022`, specifying the end year for the data.
  This parameter is optional - if not provided, the returned data goes up to the most recent year.
- `filters`: An optional dictionary containing additional filters to include in the API call.
  See the [Using filters](#using-filters) section for more details.
- `pre_process`: A boolean to specify if light cleaning of the data should be performed.
  If true, columns will be renamed to unique, machine readable names, and empty columns will be removed
- `dotstat_codes`: A boolean to specify if the API response should be translated to the dotstat schema.
  For this to work, `pre_process` must be true.
- `dataflow_version`: The dataflow version to read. Defaults to the latest version with data.
  Pass a version string to pin it. The query key is built from that version's data structure.

This basic example will get all available data (all donors, all recipients, indicators, etc) from 2018 to 2022:

```python
from oda_reader import download_dac2b

dac2b_data = download_dac2b(start_year=2018, end_year=2022)
```

You can also use filters to, for example, only get OOF gross from a specific donor to specific
recipients. In 2022, no bilateral DAC donor reports DAC2b against an individual recipient
country — only multilateral donors do, so this example uses `ALLM` (multilateral organisations):

```python
from oda_reader import download_dac2b

dac2b_data = download_dac2b(
  start_year=2022,
  end_year=2022,
  filters={"donor": "ALLM", "recipient": ["KEN", "TZA", "UGA"], "measure": "2972"}
)
```

By default, ODA Reader performs basic preprocessing of the returned data, and it converts the response to the OECD.Stat schema. These options can be turned off to get the data exactly as returned by the API.

```python
from oda_reader import download_dac2b

dac2b_data = download_dac2b(pre_process=False, dotstat_codes=False)
```

#### Bulk downloading DAC2b data

OECD publishes the entire DAC2b table as one zipped CSV, 20.6 MB compressed and 2,281,210 rows,
expanding to 459.8 MB. The `bulk_download_dac2b()` function downloads it. Saving it to disk converts
it to parquet.

It accepts the same arguments as `bulk_download_dac1()`:

- `save_to_path`: A string or `Path` object specifying a folder where the parquet file should be
  saved. If not provided, `bulk_download_dac2b` will return a Pandas DataFrame.
- `as_iterator`: If `True` the function yields `DataFrame` chunks one at a time. DAC2b is a zipped
  CSV, so this reads the whole file first and hands it back in slices. Peak memory during the
  read matches the non-iterator call. Only what you accumulate afterward is bounded.
- `use_raw_cache`: A boolean which defaults to `True`. Set to `False` to skip the on-disk cache
  and always download fresh.

**Note** that DAC2b's bulk file follows DAC1's and DAC2a's paired code/label layout: 14 columns pairing a code
with a label for each dimension (`RECIPIENT`/`Recipient`, `DONOR`/`Donor`, `PART`/`Part`,
`AIDTYPE`/`Aid type`, `DATATYPE`/`Amount type`, `TIME`/`Year`, plus `Value` and `Flags`). It
carries a `PART` dimension that `download_dac2b()`'s 26-column API response does not expose. Its
`AIDTYPE` codes use the same .Stat numbering `download_dac2b()` returns as `aidtype_code` on the
default path, so the two match directly. See
[Bulk Downloads](https://github.com/ONEcampaign/oda_reader/blob/main/docs/docs/bulk-downloads.md#dac2b-bulk-download)
in the docs for the full column comparison and the `Flags` dtype caveat.

To save the full parquet file to `example-folder` (saved as `table2b_data.parquet`):

```python
from oda_reader import bulk_download_dac2b

bulk_download_dac2b(save_to_path="./example-folder/")
```

To process the data iteratively:

```python
from oda_reader import bulk_download_dac2b

for chunk in bulk_download_dac2b(as_iterator=True):
    # process each chunk here
    ...
```

To keep the full file in memory as a Pandas DataFrame:

```python
from oda_reader import bulk_download_dac2b

dac2b_data = bulk_download_dac2b()
```

### Downloading CRS Data

The `download_crs()` function allows you to download CRS data from the data-explorer API.
It accepts a few different arguments:

- `start_year`: An integer like `2018`, specifying the starting year for the data.
  This parameter is optional - if not provided, the starting date for the dataset is used.
- `end_year`: An integer like `2022`, specifying the end year for the data.
  This parameter is optional - if not provided, the returned data goes up to the most recent year.
- `filters`: An optional dictionary containing additional filters to include in the API call.
  See the [Using filters](#using-filters) section for more details.
- `pre_process`: A boolean to specify if light cleaning of the data should be performed.
  If true, columns will be renamed to unique, machine readable names, and empty columns will be removed
- `dotstat_codes`: A boolean to specify if the API response should be translated to the dotstat schema.For this to work, `pre_process` must be true.
- `as_grant_equivalent`: A boolean to specify whether the 'flows' or 'grant equivalent' version of the CRS should be returned.
- `dataflow_version`: The dataflow version to read. Defaults to the latest version with data.
  Pass a version string to pin it. The query key is built from that version's data structure.

**Note** the `download_crs` function defaults to getting 'microdata'. That means project-level data. This is different from the approach taken by the data-explorer online, which shows semi-aggregated data. In order to view semi-aggregates, you can add `microdata: False` to the filters.

This API is quite slow, and the data can quickly get quite large. It is recommended to use filters to limit the data returned, or to use the bulk download feature (`bulk_download_crs`) to avoid repeated, slow calls to the API.

This basic example will get all available data (all donors, all recipients, indicators, etc) from 2018 to 2022. It will return 'flows' data.

```python
from oda_reader import download_crs

crs_data = download_crs(start_year=2018, end_year=2022)
```

The same example as grant equivalents would be:

```python
from oda_reader import download_crs

crs_data = download_crs(start_year=2018, end_year=2022, as_grant_equivalent=True)
```

You can also use filters to, for example, only get data for specific donors and recipients:

```python
from oda_reader import download_crs

crs_data = download_crs(
  start_year=2018, end_year=2022, filters={"donor": "DEU", "recipient": ["TGO", "NGA"]}
)
```

The filtering can get quite specific. For example, the following
query gets disbursements for ODA grants from Germany to Nigeria for
primary education, provided through multilateral organisations, in
constant prices:

```python
from oda_reader import download_crs

crs_data = download_crs(
  start_year=2022,
  end_year=2022,
  filters={
    "donor": "DEU",
    "recipient": "NGA",
    "sector": "11220",
    "measure":"11",
    "channel": "40000",
    "price_base": "Q",
  },
)
```

The data-explorer API can also return semi-aggregates, built from the CRS microdata.
That is the data that is shown online through the data-explorer.

You can get that view of the data using the ODA Reader package. However, the filters must
be used to avoid double counting.

For example, to get all ODA from the United States to Liberia in 2019. In this case
`channel` and `modality` are set to `_T` (which stands for total). Alternatively, it can
be set to specific channels or modalities to get semi-aggregates for specific channels
or modalities.

```python
from oda_reader import download_crs

crs_data = download_crs(
  start_year=2019,
  end_year=2019,
  filters={
    "donor": "USA",
    "recipient": "LBR",
    "sector": "1000",
    "measure":"100",
    "channel": "_T",
    "modality": "_T",
    "flow_type": "C",
    "price_base": "V",
    "microdata": False,
  },
)
```

By default, ODA Reader performs basic preprocessing of the returned data, and it converts the response to the OECD.Stat schema. These options can be turned off to get the data exactly as returned by the API.

```python
from oda_reader import download_crs

crs_data = download_crs(pre_process=False, dotstat_codes=False)
```

Pre-processing converts column names to distinct machine-readable names, and it sets the right data types for further analysis with Pandas. The data can also be pre-processed without translating to the OECD.Stat schema.

```python
from oda_reader import download_crs

crs_data = download_crs(pre_process=True, dotstat_codes=False)
```

#### Bulk downloading CRS data

In many situations, downloading the full CRS may be the most efficient way to conduct analysis. For example, when requesting a lot of data, or when all the project information is needed.

For those cases, ODA Reader provides tools for getting the bulk download files provided by the OECD.
The entire CRS is provided as a bare parquet file (1.18 GB, not zipped). They also provide a
'reduced' version (296 MB) which does not include certain columns in order to result in a smaller
file.

The `bulk_download_crs()` function allows you to download the full CRS data (as a parquet file)
It accepts a few different arguments:

- `save_to_path`: A string or `Path` object specifying a folder where the parquet file should be
  saved. If not provided, `bulk_download_crs` will return a Pandas DataFrame.
- `reduced_version`: A boolean which defaults to `False`. If `True` smaller file (removing certain
  columns) is downloaded and saved/returned instead.
- `as_iterator`: If `True` the function yields one `DataFrame` per row group
  instead of returning the entire file at once. This greatly reduces the peak
  memory usage when working with very large files.

**Note** that the files provided by the OECD follow the .Stat schema (codes), but their column
_names_ are snake_case (`donor_code`, `crs_id`), unlike every other bulk file, including
`download_crs_file()` below, which use PascalCase (`DonorCode`, `CrsID`). See
[Bulk Downloads](https://github.com/ONEcampaign/oda_reader/blob/main/docs/docs/bulk-downloads.md#bulk_download_crs-uses-different-column-casing-than-everything-else)
in the docs for the full comparison.

To save the full parquet file to `example-folder`:

```python
from oda_reader import bulk_download_crs

bulk_download_crs(save_to_path="./example-folder/")
```

To process the file iteratively and keep memory usage low:

```python
from oda_reader import bulk_download_crs

for chunk in bulk_download_crs(as_iterator=True):
    # process each chunk (a pandas DataFrame)
    ...
```

To keep the full file in memory as a Pandas DataFrame:

```python
from oda_reader import bulk_download_crs

full_crs = bulk_download_crs()
```

To download the smaller file to `example-folder`:

```python
from oda_reader import bulk_download_crs

bulk_download_crs(save_to_path="./example-folder/", reduced_version=True)
```

To keep the smaller file in memory as a Pandas DataFrame:

```python
from oda_reader import bulk_download_crs

full_crs = bulk_download_crs(reduced_version=True)
```

The `download_crs_file()` function allows you to download the CRS data for a specific year
(as a parquet file). It accepts a few different arguments:

- `year`: An integer specifying the year needed (e.g 2019).
- `save_to_path`: A string or `Path` object specifying a folder where the parquet file should be
  saved. If not provided, `download_crs_file` will return a Pandas DataFrame.

**Note** that the files provided by the OECD follow the .Stat schema.

To save the full parquet file to `example-folder`:

```python
from oda_reader import download_crs_file

download_crs_file(year=2022, save_to_path="./example-folder/")
```

For older years, the years are grouped in a single file. For example:

- 2004-05
- 2002-03
- 2000-01
- 1995-99
- 1973-94

In those cases, the year string can be passed as `year` to download the file.
For example, for 1995-1999:

```python
from oda_reader import download_crs_file

download_crs_file(year="1995-99", save_to_path="./example-folder/")
```

To keep the file in memory as a Pandas DataFrame, for 2017 for example:

```python
from oda_reader import download_crs_file

crs_data = download_crs_file(year=2017)
```

### Downloading CPA Data

**Country Programmable Aid (CPA)** is the share of aid that donors programme at country level. ODA Reader
downloads CPA directly from the OECD SDMX API (dataflow `DSD_CPA@DF_CRS_CPA`). CPA is activity-level
data and shares the same schema and filter set as the CRS.

The `download_cpa()` function accepts the following arguments:

- `start_year`: An integer like `2018`, specifying the starting year for the data.
  This parameter is optional - if not provided, the starting date for the dataset is used.
- `end_year`: An integer like `2022`, specifying the end year for the data.
  This parameter is optional - if not provided, the returned data goes up to the most recent year.
- `filters`: An optional dictionary containing additional filters to include in the API call.
  See the [Using filters](#using-filters) section for more details.
- `pre_process`: A boolean to specify if light cleaning of the data should be performed.
  If true, columns will be renamed to unique, machine readable names, and empty columns will be removed.
- `dotstat_codes`: A boolean to specify if the API response should be translated to the dotstat schema.
  For this to work, `pre_process` must be true.
- `dataflow_version`: The dataflow version to read. Defaults to the latest version with data.
  Pass a version string to pin it. The query key is built from that version's data structure.

**Note** `download_cpa` defaults to microdata (`microdata=True`, i.e. `MD_DIM=DD`), returning
project-level CPA records — the same default as `download_crs`.

This basic example will get CPA data for 2022:

```python
from oda_reader import download_cpa

cpa_data = download_cpa(start_year=2022, end_year=2022)
```

You can also use filters to, for example, only get data for a specific donor:

```python
from oda_reader import download_cpa

cpa_data = download_cpa(start_year=2022, end_year=2022, filters={"donor": "USA"})
```

The available filters for CPA are the same as for CRS and can be retrieved with
`get_available_filters("cpa")`.

The API holds recent years only (2022 to 2024 in December 2026). `download_cpa_file()` downloads
the OECD's file for one year, from 2010 on. It takes the same arguments as `download_crs_file()`:

```python
from oda_reader import download_cpa_file

cpa_data = download_cpa_file(year=2015)
```

The USD columns are in millions, as in `download_cpa()`. The OECD updates the API and the files
separately, so use `download_cpa()` for the newest figures of the years it holds.

### Downloading Multisystem Data

The `download_multisystem()` function allows you to download _Members total use of the
multilateral system (Multisystem)_ data from the data-explorer API.

It accepts a few different arguments:

- `start_year`: An integer like `2018`, specifying the starting year for the data.
  This parameter is optional - if not provided, the starting date for the dataset is used.
- `end_year`: An integer like `2022`, specifying the end year for the data.
  This parameter is optional - if not provided, the returned data goes up to the most recent year.
- `filters`: An optional dictionary containing additional filters to include in the API call.
  See the [Using filters](#using-filters) section for more details.
- `pre_process`: A boolean to specify if light cleaning of the data should be performed.
  If true, columns will be renamed to unique, machine readable names, and empty columns will be removed
- `dotstat_codes`: A boolean to specify if the API response should be translated to the dotstat schema. For this to work, `pre_process` must be true.
- `dataflow_version`: The dataflow version to read. Defaults to the latest version with data.
  Pass a version string to pin it. The query key is built from that version's data structure.

This API is quite slow, and the data can quickly get quite large. It is recommended to use filters to limit the data returned, or to use the bulk download feature (`bulk_download_multisystem`) to avoid repeated, slow calls to the API.

This basic example will get all available data (all donors, all recipients, indicators, etc) from 2018 to 2022.

```python
from oda_reader import download_multisystem

multisystem = download_multisystem(start_year=2018, end_year=2022)
```

You can also use filters to, for example, only get data for specific donors and recipients:

```python
from oda_reader import download_multisystem

multisystem = download_multisystem(
  start_year=2018, end_year=2022, filters={"donor": "ITA", "recipient": ["TGO", "NGA"]}
)
```

The filtering can get quite specific. For example, the following
query gets core multilateral contributions from Canada to the World Bank International
Development Association (IDA), as disbursements in current prices.

```python
from oda_reader import download_multisystem

multisystem = download_multisystem(
  start_year=2015,
  end_year=2015,
  filters={
    "donor": "CAN",
    "channel": "44002",
    "flow_type": "D",
    "price_base": "Q"
  },
)
```

By default, ODA Reader performs basic preprocessing of the returned data, and it converts the response to the OECD.Stat schema. These options can be turned off to get the data exactly as returned by the API.

```python
from oda_reader import download_multisystem

multisystem = download_multisystem(pre_process=False, dotstat_codes=False)
```

Pre-processing converts column names to distinct machine-readable names, and it sets the right data types for further analysis with Pandas. The data can also be pre-processed without translating to the OECD.Stat schema.

```python
from oda_reader import download_multisystem

multisystem = download_multisystem(pre_process=True, dotstat_codes=False)
```

#### Bulk downloading Multisystem data

In many situations, downloading the full Multisystem data may be the most efficient way to conduct analysis. For example, when requesting a lot of data, or when all the project information is needed.

For those cases, ODA Reader provides tools for getting the bulk download files provided by the OECD.
The entire Multisystem dataset is provided as a parquet file.

The `bulk_download_multisystem()` function allows you to download the full Multisystem data (as a parquet file).

It accepts a couple of arguments:

- `save_to_path`: A string or `Path` object specifying a folder where the parquet file should be
  saved. If not provided, `bulk_download_multisystem` will return a Pandas DataFrame.
- `as_iterator`: If `True` yields `DataFrame` chunks instead of loading the full
  file into memory at once.

**Note** that the files provided by the OECD follow the .Stat schema.

To save the full parquet file to `example-folder`:

```python
from oda_reader import bulk_download_multisystem

bulk_download_multisystem(save_to_path="./example-folder/")
```

To process the data iteratively:

```python
from oda_reader import bulk_download_multisystem

for chunk in bulk_download_multisystem(as_iterator=True):
    # process each chunk here
    ...
```

To keep the full file in memory as a Pandas DataFrame:

```python
from oda_reader import bulk_download_multisystem

full_multisystem = bulk_download_multisystem()
```

## Querying bulk files in place

`scan()` returns DAC1, DAC2a, DAC2b, CRS or Multisystem as one local Parquet file that DuckDB, Polars or
PyArrow can query without pandas. CRS is served as published. DAC1, DAC2a, DAC2b and Multisystem are
converted from their zipped CSV once per release, with snake_case column names that are unique
case-insensitively (`DONOR` and `Donor` become `donor_code` and `donor_name`). The returned path
is named for its release, so its bytes stay the same after a newer release is scanned.

```python
import duckdb
import oda_reader

dac1 = oda_reader.scan("dac1")
duckdb.sql(f"SELECT year, sum(value) FROM '{dac1.path}' WHERE donor_code = 4 GROUP BY year")

oda_reader.release("dac1")  # the file host's token for the current release
oda_reader.release_info("dac1")  # that token with its URL, date, release id and source
oda_reader.cache_info()     # the cached bulk files, with release, size and staleness
```

`scan()` and `release()` take `offline=True` (no network request), `refresh=True` (download
again) and `cache_dir=` (a cache root for this call only). See
[Bulk Downloads](docs/docs/bulk-downloads.md#query-bulk-files-in-place-with-scan) for the column names
and release tokens.

## Using filters

When using ODA Reader, you can apply filters to refine the data you retrieve from the API. This applies to all tools except for the bulk download functions.

Filters allow you to specify subsets of data, making it easy to focus on the information that is most relevant to your needs.

Filters are specified as a dictionary, with keys representing the filter categories (such as donor, recipient, sector, etc.) and values representing the criteria to match, provided as single values (like a year, or a code), or lists of values (like multiple donors or multiple sectors).

You can use the `get_available_filters()` function to see the available filter parameters that
can be used for a specific dataset. Note that (for now) all filter values must be provided using
the data-explorer schema.

For example, to get the available filters for DAC1:

```python
from oda_reader import get_available_filters

dac1_filters = get_available_filters(source="dac1")
```

By default, the dictionary is also printed. To only return the object without printing,
you can set `quiet` as `True`.

```python
from oda_reader import get_available_filters

dac1_filters = get_available_filters(source="dac1", quiet=True)
```

The same applies to other sources:

```python
from oda_reader import get_available_filters

dac2a_filters = get_available_filters(source="dac2a")
dac2b_filters = get_available_filters(source="dac2b")
crs_filters = get_available_filters(source="crs")
multisystem_filters = get_available_filters(source="multisystem")
```

## Rate limiting

ODA Reader limits outgoing requests to avoid hitting the OECD API too often.
Network calls pause automatically when the limit (20 calls per minute by default)
is reached. The limit can be changed via the `API_RATE_LIMITER` object:

```python
from oda_reader import API_RATE_LIMITER

API_RATE_LIMITER.max_calls = 10
API_RATE_LIMITER.period = 60
```

## Contributing to ODA Reader

Thank you for your interest in contributing to ODA Reader. We welcome contributions from everyone to help improve this project.

Note that this project is not associated with, nor maintained by, the OECD.

### Submitting Ideas and Reporting Issues

If you have an idea for a new feature, additional functionality, or if you have encountered a bug, please feel free to submit an issue to initiate a discussion. This helps ensure alignment and prevents duplicated efforts.

### Contributing Code

To contribute code, you can fork the repository, implement your changes, and then open a pull request (PR). Please ensure that you submit an issue beforehand to discuss your proposed changes.

Your contributions are invaluable in making ODA Reader better for everyone.

### Development setup

This project uses [uv](https://docs.astral.sh/uv/) and follows the
[`bblocks-projects`](https://github.com/ONEcampaign/bblocks-projects) standard
(linting with [ruff](https://docs.astral.sh/ruff/), type checking with
[ty](https://github.com/astral-sh/ty), and pre-commit hooks).

```bash
uv sync --all-groups          # install runtime + dev/test/docs dependencies
uv run pre-commit install     # enable the git hooks

# Run the quality checks locally (these also run in CI):
uv run ruff check .
uv run ruff format --check .
uv run ty check src/oda_reader
uv run pytest -m "not integration"
```

The pre-commit hooks include a prose check, which runs [Vale](https://vale.sh) with
the house rules in `.vale.ini` on the lines each commit adds and prints what it
finds. Claude Code runs the same check after each edit, through the hook in
`.claude/settings.json`, and corrects what it finds.

### Releasing

Releases are published to [PyPI](https://pypi.org/project/oda_reader/)
automatically by the `release.yml` GitHub Actions workflow using
[trusted publishing](https://docs.pypi.org/trusted-publishers/) (OIDC — no API
tokens or secrets). The workflow runs only on tags matching `v*`, builds the
sdist and wheel with `uv build`, and publishes from the `pypi` deployment
environment.

To cut a release:

1. Bump `version` in `pyproject.toml` and add a dated entry to `CHANGELOG.md`.

1. Merge those changes to `main`.

1. Tag the release and push the tag:

   ```bash
   git tag v1.2.3
   git push origin v1.2.3
   ```

1. The `release.yml` workflow builds and publishes to PyPI. Watch the run in the
   repository's **Actions** tab.

The tag version should match the `version` in `pyproject.toml`. Trusted
publishing is configured on the PyPI project (publisher: `ONEcampaign/oda_reader`,
workflow `release.yml`, environment `pypi`); no maintainer credentials are
needed to publish.
