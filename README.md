# Brazil · IMEA

Follow Mato Grosso agricultural indicators by crop and season. Compare percentage progress at the same stage of the production calendar.

**Crops and inputs** · Python 3.11 · [Portfolio index](https://github.com/pedronipalhares/equity-research-data)

> **Download verified** · The live run produced 4 local file(s) and passed the runner’s output checks. This confirms retrieval at test time. It does not establish that every historical period is complete.

## Data and method

**Source** — `api1.imea.com.br`, `portal.imea.com.br`

1. [br_imea_direct](extractors/br_imea_direct.py) → `BR_IMEA_*_*_PERCENTAGE.csv`, `BR_IMEA_CORN_COMMERCIALIZATION_PERCENTAGE.csv`, `BR_IMEA_CORN_HARVEST_PERCENTAGE.csv` and additional files.

**Implementation guide** — [`fetch_harvest_seasons()`](extractors/br_imea_direct.py#L151) · [`extract_historical_series()`](extractors/br_imea_direct.py#L203) · [`extract_current_prices()`](extractors/br_imea_direct.py#L512) · [`_transform_historical_data()`](extractors/br_imea_direct.py#L581) · [`_transform_price_data()`](extractors/br_imea_direct.py#L636) · [`save()`](extractors/br_imea_direct.py#L815) · [`run()`](extractors/br_imea_direct.py#L825)

## Installation

Use an isolated environment. The commands below use macOS or Linux.

```sh
git clone https://github.com/pedronipalhares/br-imea-direct-extractor.git
cd br-imea-direct-extractor
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

## Access and configuration

Use your own authorized account or API key. You can export environment variables directly or create a local file with blank fields.

```sh
cp -n .env.example .env
chmod 600 .env
```

Open `.env` in a text editor. Existing environment variables take precedence. Never share the file, request headers or unredacted tracebacks.

- `IMEA_PASSWORD` — IMEA portal password.
- `IMEA_USERNAME` — IMEA portal user name.

Set `IMEA_START_DATE=YYYY-MM-DD` to bound a first run. The verification run starts in September 2026. The full history requires many monthly requests.

## Run and verify

```sh
python -m unittest -v
python run.py --check
python run.py
```

The tests load the source modules with outbound connections disabled and check local file writes, empty results, path containment and log redaction. The second command prints the [execution plan](source.json) without downloading data. The final command runs the pipeline.

## Outputs

Look under `datasets/`. The runner checks for populated files and reports how many were written during this run. A prior file can remain available when the source has no update. Check observation dates before using it.

| File or pattern | Fields and units |
| --- | --- |
| `BR_IMEA_*_*_PERCENTAGE.csv` | Source-dependent fields. Inspect the output header. |
| `BR_IMEA_CORN_COMMERCIALIZATION_PERCENTAGE.csv` | `date`, `year`, `month`, `crop`, `state`, `harvest_season`, `percentage` |
| `BR_IMEA_CORN_HARVEST_PERCENTAGE.csv` | `date`, `year`, `month`, `crop`, `state`, `harvest_season`, `percentage` |
| `BR_IMEA_CORN_PLANTING_PERCENTAGE.csv` | `date`, `year`, `month`, `crop`, `state`, `harvest_season`, `percentage` |
| `BR_IMEA_COTTON_COMMERCIALIZATION_PERCENTAGE.csv` | `date`, `year`, `month`, `crop`, `state`, `harvest_season`, `percentage` |
| `BR_IMEA_COTTON_HARVEST_PERCENTAGE.csv` | `date`, `year`, `month`, `crop`, `state`, `harvest_season`, `percentage` |
| `BR_IMEA_COTTON_PLANTING_PERCENTAGE.csv` | `date`, `year`, `month`, `crop`, `state`, `harvest_season`, `percentage` |
| `BR_IMEA_CROP_PERCENTAGE_DETAILED.csv` | Source-dependent fields. Inspect the output header. |
| `BR_IMEA_CROP_PERCENTAGE_PROGRESS.csv` | Source-dependent fields. Inspect the output header. |
| `BR_IMEA_SOY_COMMERCIALIZATION_PERCENTAGE.csv` | `date`, `year`, `month`, `crop`, `state`, `harvest_season`, `percentage` |
| `BR_IMEA_SOY_HARVEST_PERCENTAGE.csv` | `date`, `year`, `month`, `crop`, `state`, `harvest_season`, `percentage` |
| `BR_IMEA_SOY_PLANTING_PERCENTAGE.csv` | `date`, `year`, `month`, `crop`, `state`, `harvest_season`, `percentage` |
| `INFO -   BR_IMEA_CORN_COMMERCIALIZATION_PERCENTAGE.csv` | Source-dependent fields. Inspect the output header. |
| `INFO -   BR_IMEA_CORN_HARVEST_PERCENTAGE.csv` | Source-dependent fields. Inspect the output header. |
| `INFO -   BR_IMEA_CORN_PLANTING_PERCENTAGE.csv` | Source-dependent fields. Inspect the output header. |
| `INFO -   BR_IMEA_COTTON_COMMERCIALIZATION_PERCENTAGE.csv` | Source-dependent fields. Inspect the output header. |
| `INFO -   BR_IMEA_COTTON_HARVEST_PERCENTAGE.csv` | Source-dependent fields. Inspect the output header. |
| `INFO -   BR_IMEA_COTTON_PLANTING_PERCENTAGE.csv` | Source-dependent fields. Inspect the output header. |
| `INFO -   BR_IMEA_SOY_COMMERCIALIZATION_PERCENTAGE.csv` | Source-dependent fields. Inspect the output header. |
| `INFO -   BR_IMEA_SOY_HARVEST_PERCENTAGE.csv` | Source-dependent fields. Inspect the output header. |
| `INFO -   BR_IMEA_SOY_PLANTING_PERCENTAGE.csv` | Source-dependent fields. Inspect the output header. |

## Inspect a result

Run this from the repository root after a successful refresh.

```python
from pathlib import Path

import pandas as pd

files = sorted(Path("datasets").glob("BR_IMEA_*_*_PERCENTAGE.csv"))
if not files:
    raise FileNotFoundError("Check the download summary and available products.")
frame = pd.read_csv(files[0], low_memory=False)
print(files[0].name, frame.shape)
print(frame.columns.tolist())
print(frame.tail(5).to_string(index=False))
```

## Troubleshooting and reproducibility

- **Access error** — Check the provider’s availability and your access rights. For HTTP 429, wait before retrying. Keep certificate verification enabled.
- **Empty or changed output** — Compare the source release with the expected fields above. Review the parser before filling gaps or treating missing values as zero.
- **Revision history** — Archive dated copies outside Git and record the retrieval date and source release. Re-running the same query can revise prior periods.

The repository tracks code and declared reference files. Credentials, local inputs, downloaded data, logs and virtual environments stay out of Git. Review the original provider’s terms before sharing derived data.
