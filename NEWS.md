DataQualityDashboard 2.9.0
==========================
This release adds concept-level statistics checks, cohort date filtering,
per-concept SQL filters, and automated **temporal data drift analysis** for
numeric concepts.

Concept-level statistics checks
- New `numericStats` and `conceptStats` concept-level checks, enabled per
  row of the concept-level threshold CSV. The raw rows of the concept set are
  streamed into an Andromeda cache file and summarized in R, so aggregation
  work does not run on the CDM database. Outputs per check, named
  `<conceptName>_<cdmTable>_<checkName>[_unit<id>]_<suffix>.csv`: `_stats.csv`,
  `_value_as_concept_stats.csv` and `_numeric_time_stats.csv`
  (`numericStats`), `_stats.csv` and `_concept_time_stats.csv`
  (`conceptStats`). At the end of a run, the files written during that run
  are combined into `aggregated_stats.csv`,
  `aggregated_value_as_concept_stats.csv` and `aggregated_concept_stats.csv`.
  `conceptName` is normalized for file names, `_unit<id>` is added when a
  row filters on a unit, and the run stops up front if two rows would share
  output files (names compared ignoring case). Concept ids are written as
  plain integers.
- `percent_patients` / `percent_visits` use the persons and visits in
  `VISIT_OCCURRENCE` (within the cohort period, in the check's date or
  datetime mode) as denominator and can exceed 100%; they are NA when the
  denominator is 0.
- In `sqlOnly` mode only the raw-row queries of these checks are written;
  with `sqlOnlyIncrementalInsert` they are skipped.
- Monthly statistics, drift and `min_date` / `max_date` use the record's date
  column; the datetime is returned as stored. Visit counts ignore NULL
  `visit_occurrence_id`.
- These checks report no violations unless their query or computation fails;
  their results are the CSV files.
- A check on a table missing from `OMOP_CDMv*_Date_Columns.csv` is recorded
  with an error naming the missing entry.
- New `resume` parameter on `executeDqChecks()` (default `TRUE`): reuse the
  per-check Andromeda cache files of an earlier run instead of re-running the
  queries. Delete the `.andromeda` files after changing the SQL, concept set,
  cohort or filters.
- Concept-level rows for the IC3 variable set (vital signs, labs, ventilator
  settings, transfusions, scores, comorbidities, smoking status) with
  plausible value bounds.

Cohorts and filters
- New `cohortFilterType` parameter on `executeDqChecks()`: `"PersonOnly"`
  (default), `"PersonDate"` or `"PersonDateTime"` to restrict records to the
  cohort periods. `"PersonDateTime"` compares record start/end datetimes with
  the cohort datetimes. The cohort columns are chosen by their data type,
  read from the cohort table at start-up: record dates are compared with
  `cohort_start_date` / `cohort_end_date` as stored when they are DATE typed
  and with their date part when they are DATETIME / TIMESTAMP; the cohort
  datetimes are `cohort_start_datetime` / `cohort_end_datetime`, or
  `cohort_start_date` / `cohort_end_date` when those hold datetimes, provided
  the pair is datetime typed, populated for every cohort row and not all at
  midnight. Otherwise `"PersonDateTime"` compares dates, with a warning
  giving each column's type and counts; it also compares dates when the CDM
  table has no datetime columns. In `sqlOnly` mode the database is not
  inspected: the date part of the cohort date columns and
  `cohort_start_datetime` / `cohort_end_datetime` are used, as requested.
  Date columns per table are configured in
  `inst/csv/OMOP_CDMv*_Date_Columns.csv`. Date filtering applies to the
  `plausibleUnitConceptIds`, `plausibleValueLow`, `plausibleValueHigh`,
  `numericStats` and `conceptStats` checks; other checks restrict to cohort
  persons only. Persons with several cohort rows contribute their records
  once per matching cohort row.
- New `nullDatetimeRecords` parameter on `executeDqChecks()` for
  `"PersonDateTime"`: with `"matchOnDate"` (default) a record whose start or
  end datetime is NULL is compared on its start or end date with
  the cohort dates, so it is kept when it could have
  overlapped the cohort period; with `"exclude"` a NULL start datetime
  excludes the record and a NULL end datetime makes it a point at its start
  datetime. Dates are only compared with dates and datetimes with datetimes.
  The same rule applies to the person and visit denominators. The
  `numericStats` / `conceptStats` queries return a 1 / 0
  `date_fallback_match` flag, summarized as `number_date_fallback` /
  `percent_date_fallback` in their `_stats.csv` and
  `_value_as_concept_stats.csv` files.
- The CDM date / datetime columns compared by the cohort period filter are
  also used by their actual types: a `*_date` column stored as a datetime is
  compared on its date part, and a `*_datetime` column stored as DATE is
  treated as absent. Column types are read from INFORMATION_SCHEMA on
  BigQuery and DuckDB and from the JDBC driver's metadata for a query that
  returns no rows elsewhere, so time-zone-aware types (e.g. SQL Server
  DATETIMEOFFSET, PostgreSQL TIMESTAMPTZ) are recognized. An Oracle DATE
  is treated as a datetime (its date part is taken with `TRUNC()`).
- BigQuery: column types are read from `INFORMATION_SCHEMA.COLUMNS`, and
  because BigQuery cannot compare TIMESTAMP with DATE or DATETIME, cohort
  datetimes are converted to the type of the CDM column they are compared
  with, and the dates of TIMESTAMP cohort columns are taken, in the new
  `datetimeTimeZone` time zone of `executeDqChecks()` (default `"UTC"`).
  Each conversion is logged as a warning.
- `cohortDefinitionId` must be a single id.
- Table and field names are matched case-insensitively when assigning the Not
  Applicable status and when applying `tablesToExclude`.
- New `additionalSQLFilters` column in the concept-level threshold CSVs; the
  filter is added to the WHERE clause as `AND (m.<filter>)` by the same five
  checks. It must start with a column name and must not contain `{`, `}`,
  `@` or `;`.
- `plausibleValueLow` / `plausibleValueHigh` (and `plausibleUnitConceptIds`)
  accept a comma-separated list of concept ids. Rows without a unit (empty,
  `NA` or `-1`) check records whose `unit_concept_id` is NULL or 0.
- Concept ids with a short scientific form (e.g. 2000000000) now match their
  thresholds, and padded values such as `"   -1"` from the threshold CSV are
  trimmed before use.

Temporal drift analysis
- New `computeDrift` parameter on `executeDqChecks()` (default `TRUE`). Each
  `numericStats` check analyzes every (concept, unit) group, plus pooled
  `<conceptName>_<cdmTable>_overall` groups per unit, using the rows already
  cached for the check (no additional database queries):
  - regimes from non-parametric PELT change-point segmentation of the monthly
    medians (`changepoint.np`), with minimum regime length `minRegimeMonths`
    (default 3);
  - PSI, Wasserstein-1 and Jensen-Shannon divergence of each month against
    the first regime (origin) and against the month's own regime;
  - Hampel-filter flag for single outlying months (`is_extreme_month`);
  - anomaly flag: PSI against the current regime above 0.25, or Wasserstein
    against the origin above a data-driven threshold;
  - Mann-Kendall trend tests, lag-12 seasonality, Hartigan's dip test,
    first-to-last regime deltas, a priority score, and a rule-based
    `pattern_type` (`stable`, `bimodal_change`, `seasonal`,
    `transient_anomalies`, `scale_shift`, `tail_shift`, `location_shift`,
    `monotonic_trend`, `step_change`, `gradual_drift`).
- Outputs per check: `_drift_monthly.csv`, `_drift_summary.csv` and
  `_drift_histogram.csv`.
- New `maxOriginPoolSize` parameter (default 500000): cap on the origin and
  current-regime reference pools, using a seeded subsample.
- New `driftMemoryBudgetMB` parameter (default `Inf`, no subsampling): a
  number of MB or `"auto"` enables memory-adaptive, seeded per-month
  subsampling of very large concepts. Outputs record `n_obs_used`,
  `pct_obs_used` and related columns.
- New `driftLogLevel` parameter (`"quiet"`, `"normal"`, `"verbose"`). Drift
  log lines are prefixed `[drift/<concept>/<unit>]`.
- Drift sampling uses its own seeds, applied after putting each group's rows
  in a canonical order, so results do not depend on the order the database
  returns rows; the caller's random-number state is restored.
- `minRegimeMonths` must be a whole number. When no group can be processed,
  the drift CSVs are written with headers only.
- A drift failure is logged and does not fail the `numericStats` check.
- See the `DataDrift` vignette for methods, output schemas and
  interpretation.

Other
- Results written to a database table (`writeToTable`, `writeJsonResultsToTable`,
  `sqlOnlyIncrementalInsert`) are truncated to the table's column widths,
  read from `result_dataframe_ddl.sql`; truncated values end in
  `...`, and `checkid` keeps a prefix plus a hash of the full id (then `...`) so
  it stays unique. The JSON and CSV outputs keep the full values.
- Fixed `writeToCsv = TRUE` with the default `csvFile`, which failed at the
  end of the run.
- `numThreads` must be a whole number >= 1 and `writeToCsv` a logical.
- Fixed writing results to a database table on platforms that take a
  `schema.table` name literally (e.g. DuckDB), where rows went to a new table
  named `schema.table` instead of the results table.
- Reproducibility banner at the start of each run's log: DQD and R versions,
  platform, time zone, available memory, resolved drift memory budget and all
  input parameters except `connectionDetails` (only its `dbms` is logged).
- The Not Applicable status is always calculated.
- New Imports: `changepoint`, `changepoint.np`, `philentropy`, `transport`,
  `Kendall`, `diptest`. Minimum versions: `DatabaseConnector` 6.0.0,
  `Andromeda` 1.0.0.

DataQualityDashboard 2.8.3
==========================
This release adds missing plausible units to the `plausibleUnitConceptIds` check.

DataQualityDashboard 2.8.2
==========================
This release contains an update to the GitHub Actions workflow file to resolve an issue pushing the package to drat.

DataQualityDashboard 2.8.1
==========================
This release contains some minor bug fixes:

- Adds missing plausible units to the `plausibleUnitConceptIds` check
- Fixes schema references causing errors for users with cohort and/or vocabulary tables stored outside the CDM schema

It also contains some changes to enable CRAN submission.

DataQualityDashboard 2.8.0
==========================
This release includes a bugfix in the `isStandardValidConcept` check.  Previously, this check was not flagging records with a valid, non-standard concept in the concept ID field.  It was only flagging classification concepts and invalid concepts.

DataQualityDashboard 2.7.0
==========================
This release includes:

### New Checks

- **measureObservationPeriodOverlap**: This new check identifies overlapping and back-to-back observation periods, which violate CDM conventions and can cause critical issues in analyses using OHDSI tools.  See the [check documentation](https://ohdsi.github.io/DataQualityDashboard/articles/checks/measureObservationPeriodOverlap.html) for more details!

### Check Updates

**Note that these updates may result in significant changes to your DQD results. However, we hope that the results will be more accurate and actionable! Please reach out with any questions or unexpected findings.**

- Corrected [measureConditionEraCompleteness](https://ohdsi.github.io/DataQualityDashboard/articles/checks/measureConditionEraCompleteness.html) logic such that persons with no non-zero `condition_concept_id`s will *not* fail the check (it is not required or recommended to create a condition era for unmapped condition occurrences)
- Improved [standardConceptRecordCompleteness](https://ohdsi.github.io/DataQualityDashboard/articles/checks/standardConceptRecordCompleteness.html) and [sourceConceptRecordCompleteness](https://ohdsi.github.io/DataQualityDashboard/articles/checks/sourceConceptRecordCompleteness.html) logic:
  - Expanded numerator *for non-required concept ID fields* to include records with NULL concept ID and non-NULL source value 
    - Previously, missing source value mappings - a critical error - were not checked for non-required concept ID fields
    - NULL required concept ID fields are already checked in `isRequired`
  - Limited denominator to non-NULL concept ID for required fields, and to non-NULL concept ID *or* non-NULL source value for non-required fields
  - Removed the exception which only checked `unit_concept_id` fields if `value_as_number` was non-NULL (a missing numeric value does not necessarily mean that a value of 0 is acceptable for the unit concept) 
  - These changes discourage use of 0 as placeholder for missing units/statuses/etc.  For non-required fields, concept ID of 0 should only be used if a source value is available
- Refined `isStandardValidConcept`, adding non-NULL requirements for numerator and denominator in order to remove the overlap between this check and `isRequired`
- Refined `plausibleUnitConceptIds` logic:
  - Added some missing plausible units to the default threshold files
  - Removed the filter which limited the check to rows with a non-NULL `value_as_number` - a wrong unit is a wrong unit, regardless of whether a value is available
  - Added a filter which limits the check to rows with either a non-zero unit or a missing unit, thus removing the overlap between this check and `measureStandardConceptCompleteness`

### Bugfixes

- Fixed Not Applicable status assignment - in certain cases, checks were being marked as NA when they should actually have been failing or passing
- Removed `PAYER_PLAN_PERIOD.family_source_value` from `sourceValueCompleteness` check in v5.3 default threshold file (this field has no corresponding concept ID field and had this check enabled in error)
- Disabled `plausibleValueHigh` check for `DRUG_EXPOSURE.quantity` to prevent false positive failures (the default value was in fact plausible for some liquid formulations; in order to accurately measure drug quantity plausibility this check would need to be customized at the concept level)
- Casted `birth_datetime` to date in `plausibleAfterBirth` to prevent false positive failures for events occurring on the date of birth

### Enhancements

- Made `executeDqChecks` return value invisible
- Write-to-table functionality improvements:
  - In the public `writeJsonResultsToTable` function, an option is now provided to write all results to a single table (the approach used in `executeDqChecks` when `writeToTable` = TRUE). **Ultimately, the approach which writes results to 3 separate tables will be deprecated**; for now, a warning is added to prepare users for this change
  - Raise warning when write to table fails (previously, failures were silent)
- Added automated tests on DuckDB and IRIS databases
- Minor documentation updates

DataQualityDashboard 2.6.3
==========================
This release includes a patch bugfix for the `standardConceptFieldName` update described below. The added field names had previously been added in the wrong column of the threshold file; this has now been fixed.

DataQualityDashboard 2.6.2
==========================
This release includes: 

### Bugfixes

- Some fields were missing a standardConceptFieldName for the sourceValueCompleteness check, causing those checks to fail with an error. The missing field names have now been added
- Many unit plausibility checks were missing legitimate units from the list of plausible units - these have now been updated
- Sample results files in the shinyApps folder which had been causing issues for some users in rendering the Shiny app have now been removed
- The fkDomain check has been disabled for the episode.episode_object_concept_id and measurement.value_as_concept_id fields, as these fields have multiple acceptable domains. The check can only currently support a single accepted domain
- The withinVisitDates check was previously incorrectly categorized as a Conformance check; it has been recategorized as Plausibility

### New executeDqChecks Parameter

There is now a parameter, `checkSeverity`, which can be used to limit the execution of DQD to `fatal`, `convention`, and/or `characterization` checks.  Fatal checks are checks that should never fail, under any circumstance, as they relate to the relational integrity of the CDM.  Convention checks are checks on critical OMOP CDM conventions for which failures should be resolved whenever possible; however, some level of failure is unavoidable (i.e., standard concept mapping for source concepts with no suitable standard concept).  Characterization checks provide users with an understanding of the quality of the underlying data and generally will need their thresholds modified to match expectations of the source.

### Documentation

- We added 2 more check documentation pages - all DQ checks now have documentation!  Check out the newly added pages [here](https://ohdsi.github.io/DataQualityDashboard/articles/checkIndex.html) and please reach out with feedback as we continue improving our documentation!
- We fixed a bug in the exclude checks sample code in CodeToRun.R

DataQualityDashboard 2.6.1
==========================
This release includes: 

### Bugfixes

- Checks
  - `plausibleStartBeforeEnd` was failing if SOURCE_RELEASE_DATE was before CDM_RELEASE_DATE in the CDM_SOURCE table. This is the opposite of the correct logic!  The check is now updated to fail if the CDM_RELEASE_DATE is before the SOURCE_RELEASE_DATE
  - `plausibleTemporalAfter` was throwing a syntax error in BigQuery due to the format of a hardcoded date in the SQL query.  This query has now been updated to be compliant with SqlRender and the issue has been resolved
- A dependency issue was causing `viewDqDashboard` to error out in newer versions of R.  This has now been resolved
- `SqlOnly` mode was failing due to the format of the new check `plausibleGenderUseDescendants`, which takes multiple concepts as an input.  This has now been fixed

### New Results Field

- A new field has been added to the DQD results output - `executionTimeSeconds`.  This field stores the execution time in seconds of each check in numeric format.  (The existing `executionTime` field stores execution time as a string, making it difficult to use in analysis.)

### Check Threshold Updates

The default thresholds for 2 checks were discovered to be inconsistently populated and occasionally set to illogical levels.  These have now been fixed as detailed below.

- The default thresholds for `sourceValueCompleteness` have been updated as follows:
  - 10% for `_source_value` columns in condition_occurrence, measurement, procedure_occurrence, drug_exposure, and visit_occurrence tables
  - 100% for all other `_source_value` columns
- The default thresholds for `sourceConceptRecordCompleteness` have been updated as follows:
  - 10% for `_source_concept_id` columns in condition_occurrence, drug_exposure, measurement, procedure_occurrence, device_exposure, and observation tables
  - 100% for all other `_source_concept_id` columns

### New Documentation
We have continued (and nearly completed) our initiative to add more comprehensive user documentation at the data quality check level.  A dedicated documentation page is being created for each check type.  Each check's page includes detailed information about how its result is generated and what to do if it fails.  Guidance is provided for both ETL developers and data users.

Check out the newly added pages [here](https://ohdsi.github.io/DataQualityDashboard/articles/checkIndex.html) and please reach out with feedback as we continue improving our documentation!

DataQualityDashboard 2.6.0
==========================
This release includes: 

### New Checks
4 new data quality check types have been added in this release:

- `plausibleStartBeforeEnd`: The number and percent of records with a value in the **cdmFieldName** field of the **cdmTableName** that occurs after the date in the **plausibleStartBeforeEndFieldName**.
- `plausibleAfterBirth`: The number and percent of records with a date value in the **cdmFieldName** field of the **cdmTableName** table that occurs prior to birth.
- `plausibleBeforeDeath`: The number and percent of records with a date value in the **cdmFieldName** field of the **cdmTableName** table that occurs after death.
- `plausibleGenderUseDescendants`: For descendants of CONCEPT_ID **conceptId** (**conceptName**), the number and percent of records associated with patients with an implausible gender (correct gender = **plausibleGenderUseDescendants**).

The 3 temporal plausibilty checks are intended to **replace** `plausibleTemporalAfter` and `plausibleDuringLife`, for a more comprehensive and clear approach to various temporality scenarios.  `plausibleGenderUseDescendants` is intended to **replace** `plausibleGender`, to enhance readability of the DQD results and improve performance.  The replaced checks are still available and enabled by default in DQD; however, in a future major release, these checks will be deprecated.  Please plan accordingly.

For more information on the new checks, please check the [Check Type Definitions](https://ohdsi.github.io/DataQualityDashboard/articles/CheckTypeDescriptions.html) documentation page.  If you'd like to disable the deprecated checks, please see the suggested check exclusion workflow in our Getting Started code [here](https://ohdsi.github.io/DataQualityDashboard/articles/DataQualityDashboard.html).

### Check Updates
- The number of measurements checked in `plausibleUnitConceptIds` has been reduced, and the lists of plausible units for those measurements have been re-reviewed and updated for accuracy.  This change is intended to improve performance and reliability of this check.  Please file an issue if you would like to contribute additional measurements + plausible units to be checked in the future
- Some erroneous `plausibleValueLow` thresholds have been corrected to prevent false positive failures from occurring

### New Documentation
We have begun an initiative to add more comprehensive user documentation at the data quality check level.  A dedicated documentation page is being created for each check type.  Each check's page will include detailed information about how its result is generated and what to do if it fails.  Guidance is provided for both ETL developers and data users.

9 pages have been added so far, and the rest will come in a future release.  Check them out [here](https://ohdsi.github.io/DataQualityDashboard/articles/checkIndex.html) and please reach out with feedback as we continue improving our documentation!

DataQualityDashboard 2.5.0
==========================
This release includes: 

### New Feature
A new function `writeDBResultsToJson` which can be used to write DQD results previously written to a database table (by setting `writeToTable` = TRUE in `executeDqChecks` or by using the `writeJsonResultsToTable` function) into a JSON file in the standard DQD JSON format.

### Bugfixes
- DQD previously threw an error if the CDM_SOURCE table contained more than 1 row. It has now been updated to select a random row from CDM_SOURCE to use for its metadata and warn the user upon doing this. Whether or not CDM_SOURCE *should* ever contain more than 1 row is still an unresolved discussion in the community. Either way, DQD should be allowed to run if the table has been improperly populated - and perhaps check(s) should be added for its proper use once a convention is finalized
- Fixed additional field level checks (fkDomain, fkClass, plausibleTemporalAfter) to incorporate user-specified `vocabDatabaseSchema` where appropriate
- Additional minor bugfixes & refactors

DataQualityDashboard 2.4.1
==========================
This release includes: 

- Minor documentation updates
- A patch for an issue in one of DQD's transitive dependencies, `vroom`
- Test suite upgrades to run remote DB tests against OMOP v5.4, and to add Redshift to remote DB tests

DataQualityDashboard 2.4.0
==========================
This release includes:

### Threshold file updates
**The following changes involve updates to the default data quality check threshold files. If you are currently using an older version of DQD and update to v2.4.0, you may see changes in your DQD results. The failure threshold changes are fixes to incorrect thresholds in the v5.4 files and thus should result in more accurate, easier to interpret results. The unit concept ID changes ensure that long-invalid concepts will no longer be accepted as plausible measurement units.**

- The incorrect failure thresholds for `measurePersonCompleteness` and `measureValueCompleteness` were fixed in the v5.4 table & field level threshold files.  This issue has existed since v5.4 support was initially added in March 2022
  - Many `measurePersonCompleteness` checks had a threshold of 0 when it should have been 95 or 100
  - Many `measureValueCompleteness` checks had a threshold of 100 when it should have been 0, and many had no threshold (defaulting to 0) when it should have been 100
  - The thresholds have now been updated to match expectations for required/non-required tables/fields
- In the v5.2, v5.3, and v5.4 table level threshold files, `measurePersonCompleteness` for the DEATH table has been toggled to `Yes`, with a threshold of 100
- In the v5.2, v5.3, and v5.4 concept level threshold files, all references to unit concept 9117 in `plausibleUnitConceptIds` have been updated to 720870.  Concept 9117 became non-standard and was replaced with concept 720870, on 28-Mar-2022
- In the v5.2, v5.3, and v5.4 concept level threshold files, all references to unit concepts 9258 and 9259 in `plausibleUnitConceptIds` have been removed. These concepts were deprecated on 05-May-2022

### Bugfix
- Call to new function `convertJsonResultsFileCase` in Shiny app was appended with `DataQualityDashboard::`. This prevents potential issues related to package loading and function naming conflicts

Some minor refactoring of testthat files and package build configuration and some minor documentation updates were also added in this release.

DataQualityDashboard 2.3.0
==========================
This release includes:

### New features

- *New SQL-only Mode:* Setting `sqlOnly` and `sqlOnlyIncrementalInsert` to TRUE in `executeDqChecks` will return (but not run) a set of SQL queries that, when executed, will calculate the results of the DQ checks and insert them into a database table. Additionally, `sqlOnlyUnionCount` can be used to specify a number of SQL queries to union for each check type, allowing for parallel execution of these queries and potentially large performance gains. See the [SqlOnly vignette](https://ohdsi.github.io/DataQualityDashboard/articles/SqlOnly.html) for details
- *Results File Case Converter:* The new function `convertJsonResultsFileCase` can be used to convert the keys in a DQD results JSON file between snakecase and camelcase. This allows reading of v2.1.0+ JSON files in older DQD versions, and other conversions which may be necessary for secondary use of the DQD results file. See [function documentation](https://ohdsi.github.io/DataQualityDashboard/reference/convertJsonResultsFileCase.html) for details

### Bugfixes

- In the v2.1.0 release, all DQD variables were converted from snakecase to camelcase, including those in the results JSON file. This resulted in errors for users trying to view results files generated by older DQD versions in DQD v2.1.0+. This issue has now been fixed. `viewDqDashboard` will now automatically convert the case of pre-v2.1.0 results files to camelcase so that older results files may be viewed in v2.3.0+


DataQualityDashboard 2.2.0
==========================
This release includes:

### New features

- `cohortTableName` parameter added to `executeDqChecks`. Allows user to specify the name of the cohort table when running DQD on a cohort. Defaults to `"cohort"`


### Bugfixes

- Fixed several bugs in the default threshold files:
  - Updated plausible low value for specimen quantity from 1 to 0
  - Removed foreign key domains for episode object concept ID (multitude of plausible domains make checking this field infeasible)
  - Updated date format for hard-coded dates to `YYYYMMDD` to conform to SqlRender standard
  - Added DEATH checks to v5.2 and v5.3
  - Fixed field level checks to incorporate user-specified `vocabDatabaseSchema` and `cohortDatabaseSchema` where appropriate
- Removed `outputFile` parameter from DQD setup vignette (variable not set in script)
- Removed hidden BOM character from several threshold csv files, and updated csv read method to account for BOM character moving forward. This character caused an error on some operating systems
  
And some minor documentation updates for clarity/accuracy.

DataQualityDashboard 2.1.2
==========================

1. Fixing bug in cdmDatatype check SQL that was causing NULL values to fail the check.

DataQualityDashboard 2.1.1
==========================

1. Updating author list in DESCRIPTION.

DataQualityDashboard 2.1.0
==========================
This release includes:

### Bugfixes

  - cdmDatatype check, which checks that values in integer columns are integers, updated so that float values will now fail the check
  - Quotes removed from `offset` column name in v5.4 thresholds file so that this column is skipped by DQD in all cases (use of reserved word causes failures in some SQL dialects)
  - Broken images fixed in addNewCheck vignette

### HADES requirements

  - All snakecase variables updated to camelcase
  - Global variable binding R Check note resolved

DataQualityDashboard 2.0.0
===========================
This release includes:

### New check statuses

  - **Not Applicable** identifies checks with no data to support them
  - **Error** identifies checks that failed due to a SQL error

### New Checks

  - **measureConditionEraCompleteness** checks to make sure that every person with a Condition_Era record have a record in Condition_Occurrence as well
  - **withinVisitDates** looks at clinical facts and the visits they are associated with to make sure that the visit dates occur within one week on either side of the visit
  - **plausibleUnitConceptIds** identifies records with invalid Unit_Concept_Ids by Measurement_Concept_Id

### outputFolder input parameter

  - The `outputFolder` parameter for the `executeDqChecks` function is now REQUIRED and no longer has a default value.  **This may be a breaking change for users who have not specified this parameter in their script to run DQD.**

### Removal of measurement plausibility checks

  - Most plausibleValueLow and plausibleValueHigh measurement values were removed from the concept check threshold files, due to feedback from the community that many of these ranges included plausible values and as such were causing unexpected check failures. An initiative is planned to reinterrogate these ranges and add them back once the team has higher confidence that they will only flag legitimately implausible values 

### Integrated testing was also added and the package was refactored on the backend

DataQualityDashboard 1.4.1
===========================
No material changes from v1.4, this adds a correct `DESCRIPTION` file 
with the correct DQD version

DataQualityDashboard 1.4
===========================
This release provides support for `CDM v5.4` and incorporates minor bug fixes 
related to incorrectly assigned checks in the control files.

DataQualityDashboard 1.3.1
===========================
This fixes a small bug and removes a duplicate record in the concept level checks 
that was throwing an error.

DataQualityDashboard 1.3
===========================
This release includes additional concept level checks to support 
the OHDSI Symposium 2020 study-a-thon and bug fixes to the `writeJSONToTable` function. 
This is the release that study-a-thon data partners should use.

DataQualityDashboard 1.2
===========================
This is a bug fix release that updates how notes are viewed in the UI and adds 
CDM table, field, and check name to the final table.

DataQualityDashboard 1.1
===========================
This release of the Data Quality Dashboard incorporates the following features:
- Addition of notes fields in the threshold files
- Addition of notes to the UI
- Functionality to run the DQD on a cohort
- Fixes the `writeToTable`, `writeJsonToTable` functions

DataQualityDashboard 1.0
===========================
This is the first release of the OHDSI Data Quality Dashboard tool.
