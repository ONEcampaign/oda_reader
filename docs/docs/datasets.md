---
description: What each of the seven datasets holds, from DAC1 aggregates to CRS project data and AidData, with the download function and an example for each.
---

# Datasets Overview

ODA Reader provides access to seven datasets covering official development assistance (ODA), other official flows (OOF), and development finance. Each dataset serves different analytical needs.

## Quick reference

| Dataset         | What It Contains                   | Use When                                               |
| --------------- | ---------------------------------- | ------------------------------------------------------ |
| **DAC1**        | Aggregate flows by donor           | Analysing overall ODA trends, donor performance        |
| **DAC2a**       | Bilateral flows by donor-recipient | Recipient-level analysis                               |
| **DAC2b**       | Bilateral OOF and export credits   | Non-concessional flows and export credits by recipient |
| **CRS**         | Project-level microdata            | Sector analysis, project details, activity-level data  |
| **CPA**         | Country Programmable Aid           | The share of aid donors programme at country level     |
| **Multisystem** | Multilateral system usage          | Analysing multilateral channels and contributions      |
| **AidData**     | Chinese development finance        | Chinese aid flows                                      |

## DAC1: aggregate flows

**What it contains**: Total ODA and OOF by donor, aggregated across all recipients and sectors. This is the highest-level view of development assistance.

**Key dimensions**:

- Donor (bilateral donors and multilateral organisations)
- Measure type (ODA, OOF, grants, loans, etc.)
- Flow type (commitments, disbursements, grant equivalents)
- Price base (current or constant prices)
- Unit measure (USD millions, national currency, etc.)

**Use when**:

- You need donor-level totals
- Analysing overall ODA trends over time
- Comparing donor performance
- Working with high-level aggregates

**Example**:

```python
from oda_reader import download_dac1

# Get all DAC1 data for 2020-2022
data = download_dac1(start_year=2020, end_year=2022)

# Filter for ODA disbursements in constant prices
oda_constant = download_dac1(
    start_year=2020,
    end_year=2022,
    filters={
        "measure": "1010",  # Net ODA
        "flow_type": "1140",  # Disbursements
        "price_base": "Q"  # Constant prices
    }
)
```

[Read more about filtering →](filtering.md)

**Bulk download**: The full dataset is available as a single file via `bulk_download_dac1()`. See [Bulk Downloads](bulk-downloads.md#dac1-bulk-download) for details.

## DAC2a: bilateral flows by recipient

**What it contains**: Bilateral ODA and OOF flows broken down by both donor and recipient country. Shows who gives to whom.

**Key dimensions**:

- Donor (bilateral donors)
- Recipient (receiving countries and regions)
- Measure type (bilateral ODA, imputed multilateral, etc.)
- Price base (current or constant)

**Use when**:

- Analysing flows to specific recipient countries
- Understanding bilateral relationships
- Studying geographic distribution of aid
- Comparing different donors to the same recipient

**Example**:

```python
from oda_reader import download_dac2a

# Get flows to Sub-Saharan Africa from all donors
africa_flows = download_dac2a(
    start_year=2020,
    end_year=2022,
    filters={"recipient": "F6"}  # Sub-Saharan Africa
)

# Get flows from Germany to East African countries
germany_eastafrica = download_dac2a(
    start_year=2022,
    end_year=2022,
    filters={
        "donor": "DEU",
        "recipient": ["KEN", "TZA", "UGA", "RWA"]
    }
)
```

## DAC2b: other official flows and export credits

**What it contains**: Bilateral OOF and export credits broken down by donor and recipient country, the non-concessional counterpart to DAC2a's ODA flows. It shares DAC2a's dimensions and dimension order (`DSD_DAC2` covers both tables), so `build_dac2_filter`, `get_available_filters`, and the schema translation all work the same way.

**Key dimensions**: Donor, recipient, measure type, and price base, the same as DAC2a.

**Measure codes** are OOF/export-credit aggregates. The API returns them in its own `MEASURE`
numbering (`2201`, `2204`, ...). On the default path (`dotstat_codes=True`), `download_dac2b()`
converts the returned `aidtype_code` to .Stat numbering (`201`, `204`, ...), matching the codes
the bulk file carries. Filters take the API code, not the .Stat code, because filters are sent to
the API before conversion runs. `filters={"measure": "2292"}` gets you `2292` export credits
gross, and the rows come back with `aidtype_code` `292`.

| API code | .Stat code | Measure                                                   |
| -------- | ---------- | --------------------------------------------------------- |
| `2201`   | `201`      | OOF grants                                                |
| `2204`   | `204`      | OOF loans, disbursements                                  |
| `2205`   | `205`      | OOF loans, repayments                                     |
| `2217`   | `217`      | OOF equity investment                                     |
| `2250`   | `250`      | Export credits, total net                                 |
| `2255`   | `255`      | Net OOF                                                   |
| `2260`   | `260`      | Private sector instruments, net (reported from 2023)      |
| `2292`   | `292`      | Export credits, gross                                     |
| `2293`   | `293`      | Export credits, repayments                                |
| `2295`   | `295`      | Offsetting entries for debt relief (export credit claims) |
| `2296`   | `296`      | Official non-concessional flows, net                      |
| `2297`   | `297`      | Interest received on OOF                                  |
| `2298`   | `298`      | Offsetting entries for debt relief (OOF claims)           |
| `2972`   | `972`      | OOF, gross                                                |

**Use when**:

- Analysing non-concessional official flows to specific recipients
- Tracking export credit exposure by donor or recipient
- Distinguishing OOF from ODA in a donor-recipient breakdown

**Recipient-level detail comes from multilateral donors.** In 2022, no bilateral DAC donor
reports DAC2b against an individual recipient country. Germany, Japan, Korea and the United
States all report OOF and export credits only against regional and income-group aggregates
(`F6` Sub-Saharan Africa, `LDC`, `ACP`, and similar). Country-level detail comes from
multilateral donors instead, such as `ALLM` (multilateral organisations) or `5WB001` (IBRD). A
query filtering a bilateral donor to a specific recipient country returns no rows.

**Example**:

```python
from oda_reader import download_dac2b

# Get OOF and export credits to Sub-Saharan Africa from all donors
africa_oof = download_dac2b(
    start_year=2020,
    end_year=2022,
    filters={"recipient": "F6"}  # Sub-Saharan Africa
)
# -> 1,980 rows

# Get OOF, gross, from multilateral organisations to East African countries
multilateral_eastafrica = download_dac2b(
    start_year=2022,
    end_year=2022,
    filters={
        "donor": "ALLM",  # Multilateral organisations
        "recipient": ["KEN", "TZA", "UGA"],
        "measure": "2972"  # OOF, gross
    }
)
# -> 6 rows
```

**Bulk download**: The full dataset is available as a single file via `bulk_download_dac2b()`. See [Bulk Downloads](bulk-downloads.md#dac2b-bulk-download) for details. The bulk file carries a `PART` dimension that the API does not return. Its `AIDTYPE` column uses the same .Stat numbering as the table above, matching `download_dac2b()`'s `aidtype_code` directly on the default path.

## CRS: Creditor Reporting System (project-level microdata)

**What it contains**: Individual project and activity-level data with detailed information about each development assistance activity. This is the most granular dataset.

**Key dimensions**:

- Donor
- Recipient
- Sector (purpose codes at various levels of detail)
- Channel (implementing organisation type)
- Modality (grant, loan, equity, etc.)
- Flow type
- Microdata flag (True for project-level, False for semi-aggregates)

**Use when**:

- You need project-level details (descriptions, amounts, sectors)
- Analysing sector-specific flows
- Understanding implementation channels
- Detailed activity-level analysis

**Important**: CRS defaults to **microdata** (project-level). For semi-aggregates matching the online Data Explorer view, set `microdata: False` in filters.

**Example (microdata)**:

```python
from oda_reader import download_crs

# Get all health sector projects from Canada
health_projects = download_crs(
    start_year=2022,
    end_year=2022,
    filters={
        "donor": "CAN",
        "sector": "120"  # Health sector (3-digit code)
    }
)

# Each row is a project with description, amount, dates, etc.
```

**Example (semi-aggregates)**:

```python
# Get semi-aggregated CRS data (matches online Data Explorer)
semi_agg = download_crs(
    start_year=2022,
    end_year=2022,
    filters={
        "donor": "USA",
        "recipient": "NGA",
        "microdata": False,
        "channel": "_T",  # Total across all channels
        "modality": "_T"  # Total across all modalities
    }
)
```

**Performance note**: The CRS API is slow for large queries. Consider using [bulk downloads](bulk-downloads.md) for full dataset access.

## CPA: Country Programmable Aid

**What it contains**: The share of bilateral ODA that donors programme for individual partner countries. CPA strips out flows a partner country has no say over (debt relief, humanitarian aid, in-donor refugee and student costs, administrative costs, and other non-programmable items). The OECD publishes it as a separate dataflow (`DSD_CPA@DF_CRS_CPA`) derived from the CRS, so it shares the CRS schema, dimensions, and filter set.

**Key dimensions**: Same as the CRS (donor, recipient, sector, channel, modality, flow type, and the microdata flag).

**Use when**:

- You want the country-programmable slice of aid rather than total bilateral ODA
- Comparing how much of each donor's aid is programmable at country level
- Tracking programmable aid to specific recipients or sectors over time

**Important**: Like the CRS, `download_cpa` defaults to microdata (`MD_DIM=DD`) and returns project-level records. Set `"microdata": False` in `filters` for semi-aggregates. There is no grant-equivalent dataflow for CPA, so `as_grant_equivalent` is not available.

**Example**:

```python
from oda_reader import download_cpa

# Get all CPA records for 2022
cpa = download_cpa(start_year=2022, end_year=2022)

# Country-programmable aid from the United States to Nigeria
us_nga = download_cpa(
    start_year=2022,
    end_year=2022,
    filters={"donor": "USA", "recipient": "NGA"}
)
```

The available filters match the CRS and can be listed with `get_available_filters("cpa")`.

`download_cpa()` and `download_cpa_file()` both read the OECD's current CPA measure, which is derived from the CRS alone. The files apply it to every year from 2010. The OECD also has an older dataset with almost the same name (`DSD_DAC2@DF_CPA`, 2000 to 2022), which uses the previous method and which ODA Reader does not read. The OECD says the two measures should not be presented together in one time series.

OECD's API holds CPA for recent years only (2022 to 2024 in December 2026) and can time out on a large query. It also publishes one file per year, from 2010 on, which `download_cpa_file()` downloads:

```python
from oda_reader import download_cpa_file

cpa_2015 = download_cpa_file(year=2015)

# Or save to disk (a folder)
download_cpa_file(year=2015, save_to_path="./data/")
```

The USD columns are in millions, as in `download_cpa()` and the CRS files. The OECD publishes the files in thousands, and the reader converts them. The file's column names are PascalCase, such as `DonorCode`. If the OECD refuses the download, register a browser download with `register_bulk_file()` and call `download_cpa_file()` again. `bulk_download_parquet()` returns the file as published, in thousands.

The OECD updates the API and the files separately, so they can hold different data for the same year. In December 2026 the API's data was from 16 December and the files were from 8 October, and 2024 gross disbursements were 0.3% higher in the API. Use `download_cpa()` for the newest figures of the years it holds.

## Multisystem: members' use of the multilateral system

**What it contains**: Data on how DAC members use the multilateral aid system, including core contributions to multilateral organisations and earmarked funding.

**Key dimensions**:

- Donor
- Recipient (multilateral organisations)
- Channel (specific multilateral organisations)
- Flow type (commitments, disbursements)
- Measure type

**Use when**:

- Analysing multilateral contributions
- Understanding core vs. earmarked funding
- Studying specific multilateral channels (World Bank, UN agencies, etc.)

**Example**:

```python
from oda_reader import download_multisystem

# Get all multilateral contributions from France
france_multilateral = download_multisystem(
    start_year=2020,
    end_year=2022,
    filters={"donor": "FRA"}
)

# Get contributions to World Bank IDA
ida_contributions = download_multisystem(
    start_year=2020,
    end_year=2022,
    filters={"channel": "44002"}  # IDA
)
```

**Performance note**: Like CRS, Multisystem API can be slow. [Bulk download](bulk-downloads.md) is available for the full dataset.

## AidData: Chinese development finance

**What it contains**: Project-level data on Chinese development finance activities, compiled by AidData. Covers official finance from China that may not be reported to the OECD.

**Key dimensions**:

- Commitment year
- Recipient country
- Sector
- Project descriptions
- Flow amounts and types

**Use when**:

- Analysing Chinese development finance
- Comparing DAC donors with China

**Example**:

```python
from oda_reader import download_aiddata

# Get all AidData records for 2015-2020
chinese_aid = download_aiddata(start_year=2015, end_year=2020)

# AidData is downloaded as bulk file, filtered by year after download
```

**Note**: AidData comes from Excel files on the AidData website. It uses a different schema than the DAC datasets.

## Discovering available filters

Each dataset has different dimensions you can filter by. Use `get_available_filters()` to see what's available:

```python
from oda_reader import get_available_filters

# See available filters for each dataset
dac1_filters = get_available_filters("dac1")
dac2a_filters = get_available_filters("dac2a")
dac2b_filters = get_available_filters("dac2b")
crs_filters = get_available_filters("crs")
cpa_filters = get_available_filters("cpa")
multisystem_filters = get_available_filters("multisystem")
```

[Learn more about filtering →](filtering.md)

## Next steps

- **[Filtering Data](filtering.md)** - Build complex queries with multiple dimensions
- **[Bulk Downloads](bulk-downloads.md)** - Download full CRS, Multisystem, or AidData efficiently
- **[Schema modules](https://github.com/ONEcampaign/oda_reader/blob/main/src/oda_reader/schemas)** - The API and .Stat code mappings
