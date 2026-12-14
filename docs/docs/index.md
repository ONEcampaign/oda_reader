---
description: Download seven development finance datasets with ODA Reader and use Python functions for filtering, bulk files, caching and schema translation.
---

# ODA Reader

**Programmatic access to OECD DAC data**

Working with OECD Development Assistance Committee (DAC) data can be frustrating. You need to navigate multiple datasets (DAC1, DAC2a, DAC2b, CRS,...), understand complex SDMX API syntax, manage tight rate limits, and reconcile different schema versions. The OECD doesn't provide any first-party Python library to help.

Unfortunately, the OECD has a habit of introducing undocumented schema changes, breaking link URLs, and making format changes without notice. What works today might break tomorrow, making it very difficult to build robust data pipelines for research and analysis.

ODA Reader eliminates these headaches. It provides a unified Python interface that handles complexity for you: automatic search of the latest schema, consistent APIs across datasets, smart caching to reduce dependency on flaky endpoints, and schema translation between the data-explorer API and OECD.Stat formats.

**Key features**:

- **Access 7 datasets** through simple functions: DAC1, DAC2a, DAC2b, CRS, CPA, Multisystem, AidData
- **Apply filters easily**: the dictionary pattern works across datasets, but each dataset takes its own dimension names, listed by `get_available_filters()`
- **Bulk download large files** with memory-efficient streaming for the full CRS (1GB+)
- **Automatic rate limiting** and caching to work within API constraints
- **Schema translation** between Data Explorer API and OECD.Stat formats
- **Automatic version discovery** queries OECD's SDMX metadata to find the latest dataflow version, handling schema changes transparently.

**Built for researchers, analysts, and developers** who need reliable, programmatic access to ODA data without fighting infrastructure.

The [Development Finance Observatory](https://developmentfinance.org) reads OECD CRS and DAC data through ODA Reader in its pipelines.

## Quick example

```python
from oda_reader import download_dac1

# Download aggregate ODA flows from 2020-2022
data = download_dac1(start_year=2020, end_year=2022)

# Filter for specific donors
us_uk_data = download_dac1(
    start_year=2020,
    end_year=2022,
    filters={"donor": ["USA", "GBR"]}
)
```

## Next steps

- [Getting Started](getting-started.md): Install and run your first queries in 5 minutes
- [Datasets Overview](datasets.md): Learn about the 7 available datasets
