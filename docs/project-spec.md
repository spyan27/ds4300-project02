# Project 2 spec: custom ELT pipeline

## Overview

Build a custom ELT pipeline using the tools and techniques covered in class over
the last few weeks.

**Final submission:**

- A zip file of the Git repository, uploaded to Gradescope (staff do not get repo access).
- A PDF of the report, delivered as a professional slide deck.

The process has 7 steps, each with a checklist.

---

## Step 1: Plan

- [ ] Choose one of the dataset pairs from the options at the end of the assignment document.
- [ ] Find a third publicly available dataset that joins to at least one of the two datasets.
- [ ] Record the third dataset's source, name, and join key to one of the original two datasets.
- [ ] Develop 2 business questions that need all three datasets to answer.
- [ ] Document initial plans for the pipeline configuration.

## Step 2: Set up the source systems

- [ ] Load the provided datasets into a database source system appropriate for their format. Document the reason for the system chosen.
- [ ] Load the third dataset into an appropriate source system (it MAY be one of the two above). Document the reason for the choice.
- [ ] Record row or document counts for each dataset as a baseline.

## Step 3: Extract and load into the Bronze layer (Medallion architecture)

- [ ] Create a repeatable process in Python or a shell script that extracts each dataset from its source system with no transformation.
- [ ] Place it in S3 under `raw/<dataset>/<date_loaded>/` in a format appropriate for downstream use.
- [ ] Document a dataset manifest for each dataset loaded: source system, extract time, file names, row counts.
- [ ] Confirm that extracted and loaded datasets match the row/document counts from Step 2.
- [ ] Make extract and load safe to rerun: running it twice on the same day must not duplicate data.

## Step 4: Data cleaning (transformation)

- [ ] Read the raw files in S3 with Spark.
- [ ] Set explicit data types for all attributes.
- [ ] Flatten nested JSON into columns; explode arrays into child tables.
- [ ] Normalize join keys: trim whitespace, fix character case, handle diacritical marks, restore leading zeros if necessary.
- [ ] Check for duplicate records. Remove or flag them (based on the business questions) and document counts of removed or flagged records.
- [ ] Write each cleaned dataset as an Iceberg table.

## Step 5: Data integration (transformation)

- [ ] Join the three datasets on their normalized keys.
- [ ] Document counts of rows on each side that fail to join, and the hypothesized reason why.
- [ ] Build one or more curated Iceberg tables that answer the business questions from Step 1.
- [ ] Document what an individual row of each curated table represents.

## Step 6: Validation

- [ ] Compare row counts from raw → clean → curated. Document any differences.
- [ ] Check that join keys in curated tables are not null, and confirm they are unique where expected.
- [ ] Document a by-hand trace of three records moving from the source system to a curated table.
- [ ] Run the entire pipeline (including setting up and bootstrapping the source systems) as part of `docker compose up`.

## Step 7: Serve via Athena

- [ ] Register the curated tables in the Glue Data Catalog.
- [ ] Create three or more Athena views or saved queries that answer the business questions from Step 1.
- [ ] Include the query results in the final report.
- [ ] Answer the business questions with the results of those queries or views.

---

## Additional requirements

- **Don't spam data sources** with repeated requests.
- **Large datasets stay out of git**, but must still be available to staff when grading.
- **Dockerize the project** similarly to the in-class setup. Ask for help if it needs extending.
- **Submit a zip of the repo** to Gradescope rather than granting repository access.

## Report notes

Per-step notes for building the final slide deck live in
[report-notes/](report-notes/), one file per step.
