# ArXivPulse — Dataset Profile

## 1. Dataset Overview

- **Dataset:** arXiv Metadata Snapshot
- **Source:** Hugging Face — librarian-bots/arxiv-metadata-snapshot
- **Total Records:** 3,224,635 papers
- **Total Columns:** 14
- **Storage Format:** Parquet
- **Number of Parquet Shards:** 11
- **Approximate Size:** 2.70 GB

## 2. Dataset Schema

| Column | Data Type | Description |
|---|---|---|
| id | String | Unique paper identifier |
| submitter | String | Person who submitted the paper |
| authors | String | Authors as text |
| title | String | Paper title |
| comments | String | Additional comments |
| journal-ref | String | Journal reference |
| doi | String | Digital Object Identifier |
| report-no | String | Report number |
| categories | String | arXiv categories |
| license | String | Paper license |
| abstract | String | Paper abstract |
| versions | Array | Paper versions and creation dates |
| update_date | Timestamp | Last update date |
| authors_parsed | Array | Structured author names |

## 3. Missing Values

| Column | Missing Records |
|---|---:|
| id | 0 |
| submitter | 15,185 |
| authors | 0 |
| title | 0 |
| comments | 910,620 |
| journal-ref | 2,253,420 |
| doi | 1,883,554 |
| report-no | 3,030,813 |
| categories | 0 |
| license | 452,787 |
| abstract | 0 |

## 4. Text Quality

- Empty titles: 0
- Empty abstracts: 0
- Distinct titles: 3,220,130
- Distinct abstracts: 3,222,760

## 5. Category Analysis

- Total distinct categories: 176

### Top 10 Categories

| Category | Papers |
|---|---:|
| cs.LG | 295,037 |
| cs.CV | 210,724 |
| cs.AI | 208,821 |
| hep-ph | 200,541 |
| quant-ph | 189,576 |
| hep-th | 186,973 |
| gr-qc | 125,805 |
| cs.CL | 123,563 |
| cond-mat.mtrl-sci | 113,462 |
| astro-ph | 105,380 |

## 6. Authors Analysis

- Average authors per paper: 4.77
- Minimum authors: 1
- Maximum authors: 3,435
- Papers without authors: 0
- Distinct author-name strings: 2,532,447

Note: Distinct author names do not necessarily represent distinct real-world researchers.

## 7. Versions Analysis

| Number of Versions | Papers |
|---|---:|
| 1 | 1,946,593 |
| 2 | 861,376 |
| 3 | 282,604 |
| 4 | 86,416 |
| 5 | 28,247 |
| 6 | 10,293 |

The dataset contains papers with up to 30 versions.

## 8. Submission Date Analysis

- Oldest submission: 1986-04-25
- Latest submission: 2026-10-22
- Invalid submission dates: 0

The submission date is extracted from the first element of the `versions` array (`versions[0].created`).

Date parsing uses the Spark pattern:

`d MMM yyyy HH:mm:ss z`

All 3,224,635 submission dates were successfully parsed.

## 9. Duplicate IDs

- Number of duplicated ID groups: 81

These groups require further investigation before deciding whether records should be removed.

## 10. License Analysis

| License | Papers |
|---|---:|
| Nonexclusive distribution 1.0 | 1,937,681 |
| CC BY 4.0 | 604,365 |
| Missing | 452,787 |
| CC BY-NC-ND 4.0 | 92,065 |
| CC BY-NC-SA 4.0 | 67,636 |
| CC BY-SA 4.0 | 31,402 |
| CC0 1.0 | 22,443 |

## 11. Update Date Range

- Oldest update date: 2007-05-23
- Latest update date: 2026-10-23

## 12. Initial Data Quality Findings

1. All paper IDs, titles, abstracts, and categories are present.
2. No empty titles or abstracts were found.
3. All submission dates were successfully parsed after correcting the date format.
4. Some optional metadata fields have substantial missing values.
5. There are 81 duplicated ID groups that need investigation.
6. Some papers have unusually high author counts and should be investigated before applying outlier rules.

## 13. Cleaning Decisions — Pending

No records have been deleted yet.

The following decisions must be evaluated during the cleaning phase:

- Investigate duplicated IDs.
- Decide how to handle missing optional metadata.
- Standardize text fields where necessary.
- Extract structured categories and primary category.
- Convert submission dates into a consistent timestamp.
- Prepare the final schema required by the Kafka, Spark, and Elasticsearch pipeline.

---

**Status:** Initial dataset inspection completed successfully.

**Total Records Inspected:** 3,224,635