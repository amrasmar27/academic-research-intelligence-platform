#  Dataset Cleaning and Preparation

## 1. Overview

After completing the initial dataset inspection, a cleaning and preparation process was implemented using Apache Spark with Scala.

The main goal was to transform the raw arXiv metadata into a clean and structured dataset that can be used by the other components of the ArXivPulse project, including Elasticsearch-based academic search, paper analysis, and trend detection.

The original dataset contained **3,224,635 research paper records** distributed across 11 Parquet files.

The cleaning process focused on removing duplicate records, handling essential missing values, normalizing text fields, and creating additional columns that make the dataset easier to analyze and search.

## 2. Cleaning Process

### 2.1. Loading the Raw Dataset

The original dataset was loaded from all Parquet files inside the `data/` directory using Spark.

```scala
val rawDF = spark.read.parquet("data/*.parquet")
```

This allows Spark to read all 11 input files together as one DataFrame instead of processing each file separately.

**Input:** 3,224,635 records.

### 2.2. Removing Records with Missing Essential Fields

Some fields are essential for identifying and searching academic papers. Therefore, records were checked for missing or empty values in the following columns:

- `id`: Unique identifier of the paper.
- `title`: Paper title.
- `abstract`: Paper abstract.
- `categories`: Research categories assigned to the paper.

Records with null or empty values in any of these fields were excluded.

**Result:** All 3,224,635 records passed this validation. No records were removed in this step.

This ensures that every retained paper has the minimum information required for the project's search and analysis functionality.

### 2.3. Trimming Text Fields

Leading and trailing whitespace was removed from the main text columns using Spark's `trim()` function.

The affected columns include:

- `id`
- `submitter`
- `authors`
- `title`
- `comments`
- `journal-ref`
- `doi`
- `report-no`
- `categories`
- `license`
- `abstract`

This step helps maintain consistent values and prevents unwanted spaces from affecting comparisons, filtering, and indexing.

**Important:** This operation removes whitespace at the beginning and end of values. It does not remove or rewrite the scientific content inside titles or abstracts.

### 2.4. Removing Duplicate Papers

Duplicate records were identified using the paper's unique `id`.

A Spark Window function was used to group records by `id` and order them by `update_date` in descending order.

The record with the latest update date was retained, while older duplicate records were removed.

The implementation uses:

```scala
val windowSpec = Window
  .partitionBy("id")
  .orderBy(col("update_date").desc_nulls_last)
```

Then `row_number()` was used to keep only the first record in each group.

**Results:**

- Original records: 3,224,635
- Duplicate ID groups: 81
- Removed duplicate records: 93
- Records after deduplication: 3,224,542

The number of removed records is greater than the number of duplicate groups because some paper IDs appeared more than twice.

Keeping the latest metadata helps ensure that the dataset contains one record per paper ID, using the most recent available update.

### 2.5. Creating a Structured Authors List

The original dataset contains an `authors_parsed` field, which stores author information in a nested array structure.

A new column named `authors_list` was created to provide a simpler list of author names.

The transformation combines the first name and last name of each author into a readable format.

For example, an author represented as:

```text
["Asmar", "Amr", "Middle Name"]
```

is converted into:

```text
"Amr Asmar"
```

The result is an array of formatted author names.

**New column:** `authors_list` — Array of Strings.

This makes author information easier to use in future search and analysis operations.

### 2.6. Processing Research Categories

Originally, the `categories` field stored all research categories in one space-separated string.

For example:

```text
cs.AI cs.LG stat.ML
```

This was converted into an array:

```text
["cs.AI", "cs.LG", "stat.ML"]
```

The transformation uses Spark's `split()` function.

A second column named `primary_category` was created to store the first category in the array.

For the previous example:

```text
primary_category = "cs.AI"
```

**Changes:**

- `categories`: Changed from String to Array of Strings.
- `primary_category`: New String column.

This structure makes category-based filtering, grouping, and trend analysis easier.

### 2.7. Extracting the Last Updated Year

The original `update_date` field stores the date of the latest update to a paper.

A new column named `last_updated_year` was created by extracting the year from `update_date`.

For example:

```text
update_date = 2015-05-13
last_updated_year = 2015
```

**New column:** `last_updated_year` — Integer.

This field can be used for year-based filtering and analysis.

### 2.8. Extracting the First Submission Date

The `versions` field contains the different versions of a paper, including the creation date of each version.

The first element of this array represents the first submitted version.

A new column named `submitted_at` was created by extracting the `created` value from the first version.

The original date format includes a weekday prefix and the GMT timezone, for example:

```text
Sat, 31 Mar 2007 04:24:59 GMT
```

The weekday prefix was removed, and the remaining date was converted into a Spark timestamp using the appropriate date format.

**New column:** `submitted_at` — Timestamp.

### 2.9. Extracting the First Submission Year

After creating `submitted_at`, another column named `first_submission_year` was generated by extracting the year from the first submission timestamp.

For example:

```text
submitted_at = 2007-03-31 04:24:59
first_submission_year = 2007
```

**New column:** `first_submission_year` — Integer.

This is useful for analyzing when papers were originally published, independently of their latest update year.

## 3. Final Dataset Schema

After completing the cleaning and preparation operations, the dataset contains **19 columns**.

The original 14 columns were retained, with the `categories` column converted into an array, and five additional columns introduced.

| Column | Data Type | Description |
|---|---|---|
| id | String | Unique paper identifier |
| submitter | String | Person who submitted the paper |
| authors | String | Original authors field |
| title | String | Paper title |
| comments | String | Additional comments |
| journal-ref | String | Journal reference |
| doi | String | Digital Object Identifier |
| report-no | String | Report number |
| categories | Array[String] | Research categories |
| license | String | Paper license information |
| abstract | String | Paper abstract |
| versions | Array[Struct] | Paper version information |
| update_date | Timestamp | Latest update date |
| authors_parsed | Array[Array[String]] | Original parsed author information |
| authors_list | Array[String] | Formatted author names |
| primary_category | String | First assigned research category |
| last_updated_year | Integer | Year of the latest update |
| submitted_at | Timestamp | First submission date |
| first_submission_year | Integer | Year of first submission |

## 4. Missing Values Analysis

After the cleaning transformations, missing values were checked across all final columns.

The following results were obtained:

| Column | Missing Values |
|---|---:|
| id | 0 |
| submitter | 15,185 |
| authors | 0 |
| title | 0 |
| comments | 910,601 |
| journal-ref | 2,253,361 |
| doi | 1,883,486 |
| report-no | 3,030,732 |
| categories | 0 |
| license | 452,703 |
| abstract | 0 |
| versions | 0 |
| update_date | 0 |
| authors_parsed | 0 |
| authors_list | 0 |
| primary_category | 0 |
| last_updated_year | 0 |
| submitted_at | 0 |
| first_submission_year | 0 |

Missing values in optional metadata fields were retained because they do not necessarily indicate invalid records.

For example, not every paper has a DOI, journal reference, report number, or additional comments.

Removing these records would result in unnecessary data loss.

The essential fields required for the project were confirmed to be complete.

## 5. Final Dataset Quality Checks

Additional validation checks were performed on the transformed DataFrame.

| Validation Check | Result |
|---|---:|
| Invalid categories | 0 |
| Empty authors lists | 0 |
| Missing primary categories | 0 |
| Missing first submission years | 0 |

These results indicate that the newly generated fields were populated correctly for the records checked during the cleaning process.

## 6. Final Cleaning Results

The following table summarizes the main results of the cleaning process.

| Metric | Result |
|---|---:|
| Original records | 3,224,635 |
| Records removed due to missing essential fields | 0 |
| Duplicate ID groups | 81 |
| Duplicate records removed | 93 |
| Final records after deduplication | 3,224,542 |
| Original columns | 14 |
| Final columns | 19 |
| New columns | 5 |

The final dataset contains 3,224,542 records, with one retained record per paper ID.

## 7. Saving the Cleaned Dataset

After all cleaning and transformation operations were completed, the final DataFrame was saved in Parquet format.

The output location is:

```text
data/clean_data/
```

The dataset was saved using:

```scala
finalDF.write
  .mode("overwrite")
  .parquet("data/clean_data")
```

The output consists of multiple Snappy-compressed Parquet part files instead of a single large file.

This is the normal behavior of Apache Spark when writing distributed DataFrames. Each part file stores a portion of the dataset, and Spark reads all of them together when the output directory is loaded.

**Observed output:**

- Parquet part files: 67
- Total output size: Approximately 2.80 GB
- `_SUCCESS` marker: Present

The `_SUCCESS` marker confirms that Spark completed the write operation successfully.

Other project components can load the complete cleaned dataset using:

```scala
val cleanDF = spark.read.parquet("data/clean_data")
```

There is no need to load the individual Parquet files separately.

## 8. Conclusion

The cleaning and preparation stage successfully transformed the original arXiv metadata into a structured dataset suitable for the next stages of the ArXivPulse project.

The process removed duplicate paper records, validated essential fields, normalized text values, converted categories into a structured array, and extracted useful author and date information.

The final output contains 3,224,542 records and 19 columns, saved as a collection of Parquet files.

This cleaned dataset will serve as the shared input for subsequent project components, including data loading, Elasticsearch indexing, academic paper search, and research trend analysis.