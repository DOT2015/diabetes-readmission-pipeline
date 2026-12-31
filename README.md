# Diabetes Readmission Pipeline

A Databricks pipeline that cleans and summarizes 30-day hospital readmission data for diabetic patients.

## Data

- **Source:** UCI Machine Learning Repository, "Diabetes 130-US hospitals for years 1999-2008" (`diabetic_data.csv`, 101,766 encounters).
- **Not included:** The raw CSV is not stored in this repo. Download it from the UCI repository and upload it to a Databricks volume.

## Layers

| Layer | Notebook | Output table | Purpose |
|---|---|---|---|
| Bronze | `03_Bronze_Encounters_v2.py` | `bronze_encounters_v2` | Raw copy of the CSV, all columns as strings, with ingestion timestamp and source file |
| Silver | `04_Silver_Encounters.py` | `silver_encounters_v2` | Cleaning and typing, with validation checks |
| Gold | `05_Gold_Readmission.py` | `gold_readmission_by_age_v2`, `gold_readmission_by_prior_inpatient_v2` | Readmission summaries |
| Incremental Silver | `07_Silver_Incremental.py` | `silver_encounters_v2` (updated in place) | Merges only changed rows into Silver, instead of rebuilding the table. Tested on a copy: 1 row updated, 1 inserted. Not part of the scheduled job. |

```mermaid
flowchart TD
  A["Raw CSV<br/>diabetic_data.csv"] --> B["Bronze<br/>bronze_encounters_v2"]
  B --> C["Silver: apply cleaning rules"]
  C --> D{"Validation checks pass?"}
  D -- No --> X["Stop: Silver not saved, Gold skipped"]
  D -- Yes --> E["Save Silver<br/>silver_encounters_v2"]
  E --> F["Gold: readmission by age<br/>gold_readmission_by_age_v2"]
  E --> G["Gold: readmission by prior stays<br/>gold_readmission_by_prior_inpatient_v2"]
  E -. "run by hand" .-> T["Test notebook<br/>06_Silver_Tests"]
```


## Cleaning rules (Silver)

- Drop `weight` (97% missing).
- Replace `?` with `Unknown` in race, payer_code, medical_specialty and diagnosis columns.
- Replace `None` with `Not_Measured` in max_glu_serum and A1Cresult. In this dataset, `None` means the test was not ordered.
- Cast the count and duration columns to integers.
- Keep all encounters. `encounter_id` is unique. `patient_nbr` repeats by design.

## Results

- 30-day readmission rate overall: 11.2% (11,357 of 101,766 encounters).
- Rate by prior inpatient visits: 8.4% (0), 12.9% (1), 17.4% (2), 25.7% (3 or more).

These are associations, not causal effects.

## Data-quality check

The Silver notebook validates its output before saving. It fails the run if:

- The row count is not 101,766.
- Any cleaned column still contains a raw `?` or `None` marker.

Because the checks run before the write, a failed check leaves the existing Silver table unchanged. The job then skips Gold.

**Failure test:** changing the expected row count to 101,767 makes Silver fail with `AssertionError: Silver row count changed`, and Gold reports "Upstream failed". Restoring the value makes all three tasks succeed.

## Running it

Run the notebooks in order: Bronze, then Silver, then Gold. Each notebook overwrites its output table, so reruns are safe.

The notebooks also run as the Databricks job `diabetes_readmission_pipeline` (Bronze → Silver → Gold, Serverless compute). The job is manual: the source file does not change, so it has no schedule.
After Silver, run `06_Silver_Tests.py`. It checks the Silver output and the Gold totals, and fails if any check breaks.

`07_Silver_Incremental.py` is the alternative to the overwrite step for Silver. It merges incoming Bronze rows into the existing Silver table on `encounter_id`, and it updates a row only when its data changed. Use it when new data arrives in batches. It is run by hand and is not part of the job.
