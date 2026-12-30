# Copyright 2025 Observational Health Data Sciences and Informatics
#
# This file is part of DataQualityDashboard
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

#' @title Execute DQ checks
#'
#' @description This function will connect to the database, generate the sql scripts, and run the data quality checks against the database. By default, results will be written to a json file as well as a database table.
#'
#' @param connectionDetails         A connectionDetails object for connecting to the CDM database
#' @param cdmDatabaseSchema         The fully qualified database name of the CDM schema
#' @param resultsDatabaseSchema     The fully qualified database name of the results schema
#' @param vocabDatabaseSchema       The fully qualified database name of the vocabulary schema (default is to set it as the cdmDatabaseSchema)
#' @param numThreads                The number of concurrent threads to use to execute the queries (a whole number >= 1)
#' @param cdmSourceName             The name of the CDM data source
#' @param sqlOnly                   Should the SQLs be executed (FALSE) or just returned (TRUE)?
#' @param sqlOnlyUnionCount         (OPTIONAL) In sqlOnlyIncrementalInsert mode, how many SQL commands to union in each query to insert check results into results table (can speed processing when queries done in parallel). Default is 1.
#' @param sqlOnlyIncrementalInsert  (OPTIONAL) In sqlOnly mode, boolean to determine whether to generate SQL queries that insert check results and associated metadata into results table.  Default is FALSE (for backwards compatibility to <= v2.2.0)
#' @param outputFolder              The folder to output logs, SQL files, and JSON results file to
#' @param outputFile                (OPTIONAL) File to write results JSON object
#' @param verboseMode               Boolean to determine if the console will show all execution steps. Default is FALSE
#' @param writeToTable              Boolean to indicate if the check results will be written to the dqdashboard_results table in the resultsDatabaseSchema. Default is TRUE. Values longer than a results-table column (e.g. long concept id lists in concept_id, VARCHAR(255)) are truncated in the uploaded copy only, ending in "..." (checkid keeps a prefix plus a hash of the full id, then "..."); the JSON and CSV outputs keep the full values.
#' @param writeTableName            The name of the results table. Defaults to `dqdashboard_results`.  Used when sqlOnly or writeToTable is True.
#' @param writeToCsv                Boolean to indicate if the check results will be written to a csv file. Default is FALSE
#' @param csvFile                   (OPTIONAL) CSV file to write results
#' @param checkLevels               Choose which DQ check levels to execute. Default is all 3 (TABLE, FIELD, CONCEPT)
#' @param checkSeverity             Choose which DQ check severity levels to execute. Default is all 3 (fatal, convention, characterization)
#' @param checkNames                (OPTIONAL) Choose which check names to execute. Names can be found in inst/csv/OMOP_CDMv[cdmVersion]_Check_Descriptions.csv. Only the named checks run; include "cdmTable", "cdmField" and "measureValueCompleteness" for the Not Applicable status to account for missing or empty tables and fields (a warning is given otherwise).
#' @param cohortDefinitionId        The cohort definition id (a single id) for the cohort you wish to run the DQD on. The package assumes a standard OHDSI cohort table
#'                                  with the fields cohort_definition_id and subject_id.
#' @param cohortDatabaseSchema      The schema where the cohort table is located.
#' @param cohortTableName           The name of the cohort table. Defaults to `cohort`.
#' @param cohortFilterType          How to filter records by cohort dates. Options are:
#'                                  - "PersonOnly": Filter only by person_id (no date filtering)
#'                                  - "PersonDate": Filter by person_id AND record dates against the cohort dates: cohort_start_date / cohort_end_date as stored when they are
#'                                    DATE typed, otherwise (DATETIME / TIMESTAMP, or not inspected with sqlOnly) their date part.
#'                                  - "PersonDateTime": Filter by person_id AND record start/end datetimes against the cohort datetimes; records with a NULL datetime are handled by
#'                                    `nullDatetimeRecords`. The cohort datetimes are the first pair that is datetime typed, populated for every cohort row and has a time of day in
#'                                    some row: cohort_start_datetime / cohort_end_datetime, else cohort_start_date / cohort_end_date (datetimes stored in the date columns).
#'                                    The types are read from the cohort table at start-up. Falls back to the "PersonDate" comparison when the CDM table has no datetime columns (silently)
#'                                    or, with a warning giving each column's type and counts, when no cohort pair qualifies. With sqlOnly = TRUE the database is not inspected:
#'                                    cohort_start_datetime / cohort_end_datetime are used as the cohort datetimes, and the date part of cohort_start_date / cohort_end_date as the dates.
#'                                  Default is "PersonOnly". Date filtering applies only to the concept-level plausibleUnitConceptIds, plausibleValueLow, plausibleValueHigh, numericStats and conceptStats checks; all other checks restrict to cohort persons only (as with "PersonOnly"). See the DqdForCohorts vignette.
#' @param nullDatetimeRecords       How "PersonDateTime" filtering treats a record (or visit, for the stats denominators) whose datetime is NULL. Options are:
#'                                  - "matchOnDate" (default): compare the record's date with the cohort's date (cohort_start_date / cohort_end_date) instead, so a record whose
#'                                    time of day is unknown is kept when it could have overlapped the cohort period. A NULL start datetime falls back to the start date and a NULL
#'                                    end datetime to the end date (a record with neither end value is a point at its start). Dates are only compared with dates and datetimes with datetimes.
#'                                  - "exclude": a record with a NULL start datetime is excluded, and one with a NULL end datetime is treated as a point at its start datetime.
#'                                  The numericStats and conceptStats queries return a `date_fallback_match` column (1 when the record was matched on a date because a datetime was NULL,
#'                                  otherwise 0), summarized as `number_date_fallback` / `percent_date_fallback` in their `_stats.csv` and `_value_as_concept_stats.csv` files.
#'                                  Has no effect with "PersonOnly", "PersonDate", or when "PersonDateTime" falls back to comparing dates.
#' @param datetimeTimeZone          Time zone (an IANA name such as "America/New_York", or "UTC", the default) used on BigQuery, which cannot compare TIMESTAMP with DATE or
#'                                  DATETIME values, when the cohort period filter converts between them: the date of a TIMESTAMP cohort column, the time-of-day check of a
#'                                  TIMESTAMP cohort column, and a cohort datetime converted to the type (DATETIME or TIMESTAMP) of the CDM column it is compared with. Set it to
#'                                  the time zone in which the DATETIME values (local times without a zone) were recorded. A warning lists the conversions made. Not used on other platforms.
#' @param tablesToExclude           (OPTIONAL) Choose which CDM tables to exclude from the execution.
#' @param cdmVersion                The CDM version to target for the data source. Options are "5.2", "5.3", or "5.4". By default, "5.3" is used.
#' @param tableCheckThresholdLoc    The location of the threshold file for evaluating the table checks. If not specified the default thresholds will be applied.
#' @param fieldCheckThresholdLoc    The location of the threshold file for evaluating the field checks. If not specified the default thresholds will be applied.
#' @param conceptCheckThresholdLoc  The location of the threshold file for evaluating the concept checks. If not specified the default thresholds will be applied.
#' @param computeDrift              Boolean to enable the temporal data-drift analysis on numeric checks. Emits per (concept, unit) and pooled bucket-by-unit rows containing PSI, Wasserstein-1, and JSD against both the first-regime baseline and the current-regime baseline; non-parametric PELT change-point segmentation on monthly medians via changepoint.np; and a Hampel-filter outlier flag on monthly means. Adds three CSVs alongside the existing numeric stats outputs. Default TRUE.
#' @param minRegimeMonths           Minimum months required for a regime, enforced natively by changepoint.np during segmentation (minseglen). A whole number >= 1. Default is 3.
#' @param maxOriginPoolSize         Maximum number of values kept in each reference pool of the drift analysis: the origin (first-regime) pool and each current-regime pool. A larger pool is replaced by a reproducibly-seeded random subsample without replacement, drawn once per (concept, unit, pool) and used for every monthly comparison against that pool. Must be at least 1000; pass `Inf` to disable capping. Default is 500000.
#' @param resume                    Boolean controlling whether the Andromeda cache files of the numericStats and conceptStats checks are reused when present. TRUE (default) loads a check's cached query result instead of re-running its SQL. The cache is keyed only by file name, so delete the `.andromeda` files (or set FALSE) after changing the SQL, concept set, cohort, cohortFilterType, nullDatetimeRecords or additionalSQLFilters.
#' @param driftMemoryBudgetMB       Memory budget (in MB) that bounds the size of the per-month value lists built by the drift computation; months of very high-volume concepts are randomly subsampled to fit. The raw query result is already held in R memory when drift runs, so this limits drift's additional working set, not the total. Accepts `Inf` (default; no subsampling, so results do not depend on the machine), a numeric MB value (divided by `numThreads` for per-worker share), or `"auto"` (uses 25\% of the free system memory detected at start-up, divided by `numThreads`, or Inf if detection fails, e.g. on Windows without wmic; results then depend on the memory available at run time). Subsamples are seeded per (concept, unit, month), so a given budget gives reproducible results. When subsampling occurs, per-concept summary rows record `subsampled_any`, `pct_obs_used`, `n_months_subsampled`, `subsample_cap_big_months`, and per-month rows record both `n_obs` (original) and `n_obs_used`.
#' @param driftLogLevel             Verbosity of drift-computation log output. `"quiet"` emits only the per-concept summary line + abort reasons + errors (roughly 1 line per concept, plus 2 for the whole run). `"normal"` (default) also emits phase-level progress inside each concept (~10 lines per concept). `"verbose"` reserved for future per-call diagnostics.
#'
#' @return A list object of results
#'
#' @importFrom magrittr %>%
#' @import DatabaseConnector
#' @importFrom stringr str_detect regex
#' @importFrom utils packageVersion write.table
#' @importFrom rlang .data
#' @importFrom tidyselect all_of
#' @importFrom readr read_csv local_edition
#' @importFrom dplyr mutate case_when
#'
#' @export
#'
executeDqChecks <- function(connectionDetails,
                            cdmDatabaseSchema,
                            resultsDatabaseSchema,
                            vocabDatabaseSchema = cdmDatabaseSchema,
                            cdmSourceName,
                            numThreads = 1,
                            sqlOnly = FALSE,
                            sqlOnlyUnionCount = 1,
                            sqlOnlyIncrementalInsert = FALSE,
                            outputFolder,
                            outputFile = "",
                            verboseMode = FALSE,
                            writeToTable = TRUE,
                            writeTableName = "dqdashboard_results",
                            writeToCsv = FALSE,
                            csvFile = "",
                            checkLevels = c("TABLE", "FIELD", "CONCEPT"),
                            checkNames = c(),
                            checkSeverity = c("fatal", "convention", "characterization"),
                            cohortDefinitionId = c(),
                            cohortDatabaseSchema = resultsDatabaseSchema,
                            cohortTableName = "cohort",
                            cohortFilterType = "PersonOnly",
                            nullDatetimeRecords = "matchOnDate",
                            datetimeTimeZone = "UTC",
                            tablesToExclude = c("CONCEPT", "VOCABULARY", "CONCEPT_ANCESTOR", "CONCEPT_RELATIONSHIP", "CONCEPT_CLASS", "CONCEPT_SYNONYM", "RELATIONSHIP", "DOMAIN"),
                            cdmVersion = "5.3",
                            tableCheckThresholdLoc = "default",
                            fieldCheckThresholdLoc = "default",
                            conceptCheckThresholdLoc = "default",
                            computeDrift = TRUE,
                            minRegimeMonths = 3,
                            maxOriginPoolSize = 500000,
                            resume = TRUE,
                            driftMemoryBudgetMB = Inf,
                            driftLogLevel = "normal") {
  # Suppress readr's cli-formatted "Column specification" ANSI garbage from
  # the DQD log. readr::read_csv emits it via {cli} on every CSV read, and
  # ParallelLogger captures the raw ANSI escape sequences without stripping.
  # The user-visible effect: log lines like "[36mCol[39m..." — meaningless
  # noise. Restore prior value on exit so we don't affect the caller's session.
  prev_show_col_types <- getOption("readr.show_col_types")
  options(readr.show_col_types = FALSE)
  on.exit(options(readr.show_col_types = prev_show_col_types), add = TRUE)

  # Check input -------------------------------------------------------------------------------------------------------------------
  if (!any(class(connectionDetails) %in% c("connectionDetails", "ConnectionDetails"))) {
    stop("connectionDetails must be an object of class 'connectionDetails' or 'ConnectionDetails'.")
  }

  if (!str_detect(cdmVersion, regex(acceptedCdmRegex))) {
    stop("cdmVersion must contain a version of the form '5.X' where X is an integer between 2 and 4 inclusive.")
  }

  if (sqlOnlyIncrementalInsert == TRUE && sqlOnly == FALSE) {
    stop("Set `sqlOnly` to TRUE in order to use `sqlOnlyIncrementalInsert` mode.")
  }

  stopifnot(is.character(cdmDatabaseSchema), is.character(resultsDatabaseSchema), is.numeric(numThreads))
  stopifnot(is.character(cdmSourceName), is.logical(sqlOnly), is.character(outputFolder), is.logical(verboseMode))
  stopifnot(length(numThreads) == 1, numThreads >= 1, numThreads == round(numThreads))
  stopifnot(is.logical(writeToCsv), length(writeToCsv) == 1)
  if (length(cohortDefinitionId) > 1) {
    stop("cohortDefinitionId must be a single cohort id (the SQL templates filter on one cohort). You passed ",
         length(cohortDefinitionId), " ids.")
  }
  stopifnot(is.logical(computeDrift), length(computeDrift) == 1)
  stopifnot(is.numeric(minRegimeMonths), length(minRegimeMonths) == 1,
            minRegimeMonths >= 1, minRegimeMonths == round(minRegimeMonths))
  stopifnot(is.numeric(maxOriginPoolSize), length(maxOriginPoolSize) == 1,
            is.infinite(maxOriginPoolSize) || maxOriginPoolSize >= 1000)
  stopifnot(is.logical(resume), length(resume) == 1)
  stopifnot(
    length(driftMemoryBudgetMB) == 1 &&
      (identical(driftMemoryBudgetMB, "auto") ||
       (is.numeric(driftMemoryBudgetMB) &&
        (is.infinite(driftMemoryBudgetMB) || driftMemoryBudgetMB > 0)))
  )
  stopifnot(
    is.character(driftLogLevel), length(driftLogLevel) == 1,
    driftLogLevel %in% c("quiet", "normal", "verbose")
  )

  # Resolve "auto" / numeric MB / Inf into a per-worker byte budget. When
  # detection fails we fall through to Inf (no subsampling). Any diagnostic
  # message about detection failure is emitted via .logRunConfig() below.
  driftMemoryBudgetBytes <- .resolveMemoryBudgetBytes(
    driftMemoryBudgetMB, numThreads = numThreads, share = 0.25
  )
  stopifnot(is.logical(writeToTable), is.character(checkLevels))
  stopifnot(is.numeric(sqlOnlyUnionCount) && sqlOnlyUnionCount > 0)
  stopifnot(is.logical(sqlOnlyIncrementalInsert))
  stopifnot(is.character(cohortDatabaseSchema), is.character(cohortTableName))

  if (!all(checkLevels %in% c("TABLE", "FIELD", "CONCEPT"))) {
    stop('checkLevels argument must be a subset of c("TABLE", "FIELD", "CONCEPT").
         You passed in ', paste(checkLevels, collapse = ", "))
  }

  if (!all(checkSeverity %in% c("fatal", "convention", "characterization"))) {
    stop('checkSeverity argument must be a subset of c("fatal", "convention", "characterization").
         You passed in ', paste(checkSeverity, collapse = ", "))
  }

  if (!cohortFilterType %in% c("PersonOnly", "PersonDate", "PersonDateTime")) {
    stop('cohortFilterType must be one of "PersonOnly", "PersonDate", or "PersonDateTime". You passed in "', cohortFilterType, '"')
  }

  if (length(nullDatetimeRecords) != 1 || !nullDatetimeRecords %in% c("matchOnDate", "exclude")) {
    stop('nullDatetimeRecords must be one of "matchOnDate" or "exclude". You passed in "',
         paste(nullDatetimeRecords, collapse = ", "), '"')
  }

  # The time zone is written into the SQL as a literal
  if (!is.character(datetimeTimeZone) || length(datetimeTimeZone) != 1 ||
      !grepl("^[A-Za-z0-9_+:/-]+$", datetimeTimeZone)) {
    stop('datetimeTimeZone must be a single time zone name such as "UTC" or "America/New_York". You passed in "',
         paste(datetimeTimeZone, collapse = ", "), '"')
  }

  stopifnot(
    is.null(checkNames) | is.character(checkNames),
    is.character(checkSeverity),
    is.null(tablesToExclude) | is.character(tablesToExclude)
  )
  stopifnot(is.character(cdmVersion))

  # Warning if check names for determining NA is missing
  if (length(checkNames) > 0 && !.containsNAchecks(checkNames)) {
    warning("Missing check names to calculate the 'Not Applicable' status.")
  }

  # Reproducibility banner: log environment + all input parameters (except
  # connectionDetails which may contain credentials). Users re-running months
  # later can pull this out of the DQD log to reconstruct the exact call.
  # Wrapped in tryCatch so any formatting error in the banner cannot silently
  # abort the whole run — banner failure should be diagnostic, not fatal.
  # Emit a marker BEFORE .logRunConfig so we can distinguish "banner skipped
  # because of an installed-version mismatch" (no marker) from "banner ran"
  # (marker present).
  ParallelLogger::logInfo("[config] emitting reproducibility banner...")
  tryCatch(.logRunConfig(
    params = list(
      cdmDatabaseSchema = cdmDatabaseSchema,
      resultsDatabaseSchema = resultsDatabaseSchema,
      vocabDatabaseSchema = vocabDatabaseSchema,
      cdmSourceName = cdmSourceName,
      numThreads = numThreads,
      sqlOnly = sqlOnly,
      sqlOnlyUnionCount = sqlOnlyUnionCount,
      sqlOnlyIncrementalInsert = sqlOnlyIncrementalInsert,
      outputFolder = outputFolder,
      outputFile = outputFile,
      verboseMode = verboseMode,
      writeToTable = writeToTable,
      writeTableName = writeTableName,
      writeToCsv = writeToCsv,
      csvFile = csvFile,
      checkLevels = checkLevels,
      checkNames = checkNames,
      checkSeverity = checkSeverity,
      cohortDefinitionId = cohortDefinitionId,
      cohortDatabaseSchema = cohortDatabaseSchema,
      cohortTableName = cohortTableName,
      cohortFilterType = cohortFilterType,
      nullDatetimeRecords = nullDatetimeRecords,
      datetimeTimeZone = datetimeTimeZone,
      tablesToExclude = tablesToExclude,
      cdmVersion = cdmVersion,
      tableCheckThresholdLoc = tableCheckThresholdLoc,
      fieldCheckThresholdLoc = fieldCheckThresholdLoc,
      conceptCheckThresholdLoc = conceptCheckThresholdLoc,
      computeDrift = computeDrift,
      minRegimeMonths = minRegimeMonths,
      maxOriginPoolSize = maxOriginPoolSize,
      resume = resume,
      driftMemoryBudgetMB = driftMemoryBudgetMB,
      driftLogLevel = driftLogLevel
    ),
    connectionDetails = connectionDetails,
    driftMemoryBudgetBytes = driftMemoryBudgetBytes,
    availableBytes = .availableMemoryBytes()
  ),
    error = function(e) {
      # If anything in the banner fails, at least mark that we tried and
      # surface the error rather than silently skipping the banner entirely.
      ParallelLogger::logWarn(sprintf(
        "Run-configuration banner failed: %s (drift banner skipped)",
        conditionMessage(e)))
    })

  # temporary patch to work around vroom 1.6.4 bug
  readr::local_edition(1)

  # capture metadata -----------------------------------------------------------------------
  if (!sqlOnly) {
    connection <- DatabaseConnector::connect(connectionDetails = connectionDetails)
    sql <- SqlRender::render(
      sql = "select * from @cdmDatabaseSchema.cdm_source;",
      cdmDatabaseSchema = cdmDatabaseSchema
    )
    sql <- SqlRender::translate(sql = sql, targetDialect = connectionDetails$dbms)
    metadata <- DatabaseConnector::querySql(connection = connection, sql = sql, snakeCaseToCamelCase = TRUE)
    if (nrow(metadata) < 1) {
      stop("Please populate the cdm_source table before executing data quality checks.")
    }
    if (nrow(metadata) > 1) {
      metadata <- metadata[1, ]
      warning("The cdm_source table has more than 1 row. A single row from this table has been selected to populate DQD metadata.")
    }
    metadata$dqdVersion <- as.character(packageVersion("DataQualityDashboard"))

    # Choose the cohort columns the period filter compares with, by their
    # data type and content: cohort_start_date / cohort_end_date may be DATE
    # or DATETIME, and cohort_start_datetime / cohort_end_datetime may be
    # absent, partly populated, DATE typed or hold dates at midnight.
    cohortDateColumns <- .resolveCohortDateColumns(NULL, "PersonOnly", connectionDetails$dbms, datetimeTimeZone)
    if (length(cohortDefinitionId) > 0 && cohortFilterType != "PersonOnly") {
      cohortDateColumns <- .detectCohortDateColumns(
        connection = connection,
        dbms = connectionDetails$dbms,
        cohortDatabaseSchema = cohortDatabaseSchema,
        cohortTableName = cohortTableName,
        cohortDefinitionId = cohortDefinitionId,
        cohortFilterType = cohortFilterType,
        timeZone = datetimeTimeZone
      )
    }

    DatabaseConnector::disconnect(connection)
  } else {
    metadata <- data.frame(
      dqdVersion = as.character(packageVersion("DataQualityDashboard")),
      cdmSourceName = cdmSourceName
    )
    # sqlOnly mode cannot inspect the database: cohort dates are compared
    # on the date part of cohort_start_date / cohort_end_date (correct for
    # DATE and DATETIME columns), and PersonDateTime compares record
    # datetimes with cohort_start_datetime / cohort_end_datetime, which must
    # then be populated datetimes when the generated SQL is run.
    cohortDateColumns <- .resolveCohortDateColumns(NULL, cohortFilterType, connectionDetails$dbms, datetimeTimeZone)
    if (cohortDateColumns$useDatetime && length(cohortDefinitionId) > 0) {
      ParallelLogger::logInfo(paste(
        "sqlOnly with cohortFilterType = 'PersonDateTime': the generated SQL compares record",
        "datetimes with cohort_start_datetime / cohort_end_datetime (not verified against the database)."
      ))
    }
  }

  # Setup output folder ------------------------------------------------------------------------------------------------------------
  if (!dir.exists(outputFolder)) {
    dir.create(path = outputFolder, recursive = TRUE)
  }

  if (dir.exists(file.path(outputFolder, "errors"))) {
    unlink(file.path(outputFolder, "errors"), recursive = TRUE)
  }

  dir.create(file.path(outputFolder, "errors"), recursive = TRUE)

  # Log execution -----------------------------------------------------------------------------------------------------------------
  logFileName <- sprintf("log_DqDashboard_%s.txt", cdmSourceName)
  unlink(file.path(outputFolder, logFileName))

  if (verboseMode) {
    appenders <- list(
      ParallelLogger::createConsoleAppender(layout = ParallelLogger::layoutTimestamp),
      ParallelLogger::createFileAppender(
        layout = ParallelLogger::layoutParallel,
        fileName = file.path(outputFolder, logFileName)
      )
    )
  } else {
    appenders <- list(ParallelLogger::createFileAppender(
      layout = ParallelLogger::layoutParallel,
      fileName = file.path(outputFolder, logFileName)
    ))
  }


  logger <- ParallelLogger::createLogger(
    name = "DqDashboard",
    threshold = "INFO",
    appenders = appenders
  )
  ParallelLogger::registerLogger(logger = logger)
  on.exit(ParallelLogger::unregisterLogger("DqDashboard", silent = TRUE))

  # load Threshold CSVs ----------------------------------------------------------------------------------------

  startTime <- Sys.time()

  checkDescriptionsDf <- read_csv(
    file = system.file(
      "csv",
      sprintf("OMOP_CDMv%s_Check_Descriptions.csv", cdmVersion),
      package = "DataQualityDashboard"
    )
  )
  checkDescriptionsDf <- as.data.frame(checkDescriptionsDf)

  tableChecks <- .readThresholdFile(
    checkThresholdLoc = tableCheckThresholdLoc,
    defaultLoc = sprintf("OMOP_CDMv%s_Table_Level.csv", cdmVersion)
  )

  fieldChecks <- .readThresholdFile(
    checkThresholdLoc = fieldCheckThresholdLoc,
    defaultLoc = sprintf("OMOP_CDMv%s_Field_Level.csv", cdmVersion)
  )

  conceptChecks <- .readThresholdFile(
    checkThresholdLoc = conceptCheckThresholdLoc,
    defaultLoc = sprintf("OMOP_CDMv%s_Concept_Level.csv", cdmVersion)
  )
  # ensure we use only checks that are intended to be run -----------------------------------------

  if (length(tablesToExclude) > 0) {
    tablesToExclude <- toupper(tablesToExclude)
    ParallelLogger::logInfo(sprintf("CDM Tables skipped: %s", paste(tablesToExclude, collapse = ", ")))
    tableChecks <- tableChecks[!toupper(tableChecks$cdmTableName) %in% tablesToExclude, ]
    fieldChecks <- fieldChecks[!toupper(fieldChecks$cdmTableName) %in% tablesToExclude, ]
    conceptChecks <- conceptChecks[!toupper(conceptChecks$cdmTableName) %in% tablesToExclude, ]
  }

  ## remove offset from being checked as it is a reserved word in some databases
  fieldChecks <- subset(fieldChecks, fieldChecks$cdmFieldName != "offset")

  tableChecks <- dplyr::mutate(tableChecks, schema = dplyr::case_when(
    schema == "CDM" ~ cdmDatabaseSchema,
    schema == "VOCAB" ~ vocabDatabaseSchema,
    schema == "COHORT" ~ cohortDatabaseSchema,
    TRUE ~ cdmDatabaseSchema
  ))

  fieldChecks <- merge(x = fieldChecks, y = tableChecks[, c("cdmTableName", "schema")], by = "cdmTableName", all.x = TRUE)

  checksToInclude <- checkDescriptionsDf$checkName[sapply(checkDescriptionsDf$checkName, function(check) {
    !is.null(eval(parse(text = sprintf("tableChecks$%s", check)))) |
      !is.null(eval(parse(text = sprintf("fieldChecks$%s", check)))) |
      !is.null(eval(parse(text = sprintf("conceptChecks$%s", check))))
  })]

  checkDescriptionsDf <- checkDescriptionsDf[checkDescriptionsDf$checkLevel %in% checkLevels &
    checkDescriptionsDf$severity %in% checkSeverity &
    checkDescriptionsDf$evaluationFilter != "" &
    checkDescriptionsDf$sqlFile != "" &
    checkDescriptionsDf$checkName %in% checksToInclude, ]

  if (length(checkNames) > 0) {
    checkDescriptionsDf <- checkDescriptionsDf[checkDescriptionsDf$checkName %in% checkNames, ]
  }

  if (nrow(checkDescriptionsDf) == 0) {
    stop("No checks are available based on excluded tables. Please review tablesToExclude.")
  }

  if ("plausibleDuringLife" %in% checkDescriptionsDf$checkName) {
    warning("DEPRECATION WARNING - The plausibleDuringLife check has been reimplemented with the plausibleBeforeDeath check.")
  }

  if ("plausibleTemporalAfter" %in% checkDescriptionsDf$checkName) {
    warning("DEPRECATION WARNING - The plausibleTemporalAfter check has been reimplemented with the plausibleAfterBirth and plausibleStartBeforeEnd checks.")
  }

  if ("plausibleGender" %in% checkDescriptionsDf$checkName) {
    warning("DEPRECATION WARNING - The plausibleGender check has been reimplemented with the plausibleGenderUseDescendants check.")
  }

  # Stats checks write a cache and CSVs per concept row; stop before any query
  # runs if two rows would write to the same files
  if (!sqlOnly) {
    .checkStatsFileStems(checkDescriptionsDf, conceptChecks)
  }

  # Data types of the CDM date / datetime columns the cohort period filter
  # compares: a record date column stored as a datetime is compared on its
  # date part, a datetime column stored as DATE counts as absent, and on
  # BigQuery cohort datetimes are converted to the CDM column's type
  recordColumnTypes <- list()
  if (!sqlOnly && length(cohortDefinitionId) > 0 && cohortFilterType != "PersonOnly") {
    typeConnection <- DatabaseConnector::connect(connectionDetails = connectionDetails)
    recordColumnTypes <- tryCatch(
      .detectRecordColumnTypes(typeConnection, connectionDetails$dbms, cdmDatabaseSchema,
                               unique(conceptChecks$cdmTableName), cdmVersion),
      error = function(e) {
        ParallelLogger::logWarn(sprintf("Could not read the CDM column types: %s", conditionMessage(e)))
        list()
      },
      finally = DatabaseConnector::disconnect(typeConnection))
    .logDatetimeConversions(connectionDetails$dbms, cohortDateColumns, recordColumnTypes, datetimeTimeZone)
  }

  checkDescriptions <- split(checkDescriptionsDf, seq_len(nrow(checkDescriptionsDf)))

  connection <- NULL
  if (numThreads == 1 && !sqlOnly) {
    connection <- DatabaseConnector::connect(connectionDetails = connectionDetails)
  }

  fieldChecks$cdmFieldName <- toupper(fieldChecks$cdmFieldName)
  conceptChecks$cdmFieldName <- toupper(conceptChecks$cdmFieldName)

  cluster <- ParallelLogger::makeCluster(numberOfThreads = numThreads, singleThreadToMain = TRUE)
  resultsList <- ParallelLogger::clusterApply(
    cluster = cluster, x = checkDescriptions,
    fun = .runCheck,
    tableChecks,
    fieldChecks,
    conceptChecks,
    connectionDetails,
    connection,
    cdmDatabaseSchema,
    vocabDatabaseSchema,
    resultsDatabaseSchema,
    writeTableName,
    cohortDatabaseSchema,
    cohortTableName,
    cohortDefinitionId,
    cohortFilterType,
    cohortDateColumns,
    nullDatetimeRecords,
    recordColumnTypes,
    datetimeTimeZone,
    cdmVersion,
    outputFolder,
    sqlOnlyUnionCount,
    sqlOnlyIncrementalInsert,
    sqlOnly,
    computeDrift,
    minRegimeMonths,
    maxOriginPoolSize,
    resume,
    driftMemoryBudgetBytes,
    driftLogLevel,
    progressBar = TRUE
  )
  ParallelLogger::stopCluster(cluster = cluster)

  if (numThreads == 1 && !sqlOnly) {
    DatabaseConnector::disconnect(connection = connection)
  }

  allResults <- NULL

  if (!sqlOnly) {
    checkResults <- do.call(rbind, resultsList)

    # evaluate thresholds-------------------------------------------------------------------
    checkResults <- .evaluateThresholds(
      checkResults = checkResults,
      tableChecks = tableChecks,
      fieldChecks = fieldChecks,
      conceptChecks = conceptChecks
    )

    # create overview
    overview <- .summarizeResults(checkResults = checkResults)

    endTime <- Sys.time()
    delta <- endTime - startTime

    # Create result
    allResults <- list(
      startTimestamp = startTime,
      endTimestamp = endTime,
      executionTime = sprintf("%.0f %s", delta, attr(delta, "units")),
      # new variable executionTimeSeconds added to store execution time in seconds
      executionTimeSeconds = as.numeric(delta),
      CheckResults = checkResults,
      Metadata = metadata,
      Overview = overview
    )

    # Write result
    if (nchar(outputFile) == 0) {
      endTimestamp <- format(endTime, "%Y%m%d%H%M%S")
      outputFile <- sprintf("%s-%s.json", tolower(metadata$cdmSourceAbbreviation), endTimestamp)
    }

    .writeResultsToJson(allResults, outputFolder, outputFile)

    # Aggregate stats CSV files
    .aggregateStatsCsvFiles(outputFolder, since = startTime)

    ParallelLogger::logInfo("Execution Complete")
  } else {
    .writeDDL(resultsDatabaseSchema, writeTableName, connectionDetails$dbms, outputFolder)
  }

  # write to table ----------------------------------------------------------------------

  if (!sqlOnly && writeToTable) {
    .writeResultsToTable(
      connectionDetails = connectionDetails,
      resultsDatabaseSchema = resultsDatabaseSchema,
      checkResults = allResults$CheckResults,
      writeTableName = writeTableName,
      cohortDefinitionId = cohortDefinitionId
    )
  }

  # write to CSV ----------------------------------------------------------------------

  if (!sqlOnly && writeToCsv) {
    if (nchar(csvFile) == 0) {
      csvFile <- sprintf("%s.csv", sub(pattern = "(.*)\\..*$", replacement = "\\1", basename(outputFile)))
    }
    .writeResultsToCsv(
      checkResults = allResults$CheckResults,
      csvPath = file.path(outputFolder, csvFile)
    )
  }

  invisible(allResults)
}

#' Internal function to determine if the connection needs auto commit
#'
#' @param connectionDetails A connectionDetails object for connecting to the CDM database
#' @param connection A connection for connecting to the CDM database using the DatabaseConnector::connect(connectionDetails) function.
#'
#' @return A logical value indicating if the connection needs auto commit
#'
#' @keywords internal
#'
.needsAutoCommit <- function(connectionDetails, connection) {
  autoCommit <- FALSE
  if (!is.null(connection)) {
    if (inherits(connection, "DatabaseConnectorJdbcConnection")) {
      if (connectionDetails$dbms %in% c("postgresql", "redshift")) {
        autoCommit <- TRUE
      }
    }
  }
  return(autoCommit)
}

#' Internal function to aggregate stats CSV files
#'
#' Combines the per-check stats CSVs written during this run into one file per
#' output type. Per-check files are named
#' `<conceptName>_<cdmTable>_<checkName>[_unit<id>]_<suffix>.csv` (see `.statsFileStem`),
#' so each file is assigned by its check name and suffix rather than by
#' inspecting its contents:
#'   * `*_numericStats[_unit<id>]_stats.csv`                  -> `aggregated_stats.csv`
#'   * `*_numericStats[_unit<id>]_value_as_concept_stats.csv` -> `aggregated_value_as_concept_stats.csv`
#'   * `*_conceptStats[_unit<id>]_stats.csv`                  -> `aggregated_concept_stats.csv`
#'
#' Each aggregated file adds a `source_file` column naming the per-check file a
#' row came from. An aggregated file left by an earlier run is removed when
#' this run produced no inputs for it.
#'
#' Only files modified at or after `since` are included, so outputs left in the
#' folder by earlier runs (for example with a different cohort) are ignored.
#'
#' @param outputFolder The folder containing the individual stats CSV files
#' @param since        A POSIXct time; only files modified at or after this
#'                     time are aggregated. NULL includes every matching file.
#'
#' @keywords internal
#'
.aggregateStatsCsvFiles <- function(outputFolder, since = NULL) {
  # The optional "_unit<digits>" part is the unit suffix of .statsFileStem()
  targets <- list(
    list(pattern = "_numericStats(_unit[0-9_]+)?_stats\\.csv$",
         output = "aggregated_stats.csv"),
    list(pattern = "_numericStats(_unit[0-9_]+)?_value_as_concept_stats\\.csv$",
         output = "aggregated_value_as_concept_stats.csv"),
    list(pattern = "_conceptStats(_unit[0-9_]+)?_stats\\.csv$",
         output = "aggregated_concept_stats.csv")
  )

  for (target in targets) {
    files <- list.files(outputFolder, pattern = target$pattern, full.names = TRUE)
    files <- files[!grepl("^aggregated_", basename(files))]
    if (!is.null(since) && length(files) > 0) {
      # Truncate to whole seconds: some file systems store mtime at 1 s resolution
      cutoff <- as.POSIXct(floor(as.numeric(since)), origin = "1970-01-01")
      files <- files[file.info(files)$mtime >= cutoff]
    }
    aggregatedPath <- file.path(outputFolder, target$output)
    if (length(files) == 0) {
      # Do not leave an aggregate from an earlier run looking current
      if (file.exists(aggregatedPath)) {
        file.remove(aggregatedPath)
        ParallelLogger::logInfo(sprintf("No %s inputs in this run; removed the earlier %s", target$output, aggregatedPath))
      }
      next
    }

    ParallelLogger::logInfo(sprintf("Aggregating %d files into %s", length(files), target$output))
    dfs <- lapply(files, function(f) {
      tryCatch({
        # Read id columns as text so large ids are not re-parsed as doubles
        # (and later written as e.g. "2e+09"); concept ids and the synthetic
        # "<bucket>_overall" labels share the measurement_concept_id column
        header <- names(utils::read.csv(f, nrows = 1, check.names = FALSE))
        idCols <- intersect(c("measurement_concept_id", "unit_concept_id", "value_as_concept_id"), header)
        df <- utils::read.csv(f, stringsAsFactors = FALSE,
                              colClasses = stats::setNames(rep("character", length(idCols)), idCols))
        df$source_file <- basename(f)
        df
      }, error = function(e) {
        ParallelLogger::logWarn(sprintf("Could not read %s: %s", f, e$message))
        NULL
      })
    })
    dfs <- Filter(Negate(is.null), dfs)
    if (length(dfs) == 0) next

    utils::write.csv(dplyr::bind_rows(dfs), aggregatedPath, row.names = FALSE)
    ParallelLogger::logInfo(sprintf("Wrote %s", aggregatedPath))
  }
}
