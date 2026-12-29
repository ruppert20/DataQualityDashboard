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

#' Internal function to run and process each data quality check.
#'
#' @param checkDescription          The description of the data quality check
#' @param tableChecks               A dataframe containing the table checks
#' @param fieldChecks               A dataframe containing the field checks
#' @param conceptChecks             A dataframe containing the concept checks
#' @param connectionDetails         A connectionDetails object for connecting to the CDM database
#' @param connection                A connection for connecting to the CDM database using the DatabaseConnector::connect(connectionDetails) function.
#' @param cdmDatabaseSchema         The fully qualified database name of the CDM schema
#' @param vocabDatabaseSchema       The fully qualified database name of the vocabulary schema (default is to set it as the cdmDatabaseSchema)
#' @param resultsDatabaseSchema     The fully qualified database name of the results schema
#' @param writeTableName            The table tor write DQD results to. Used when sqlOnly or writeToTable is True.
#' @param cohortDatabaseSchema      The schema where the cohort table is located.
#' @param cohortTableName           The name of the cohort table.
#' @param cohortDefinitionId        The cohort definition id for the cohort you wish to run the DQD on. The package assumes a standard OHDSI cohort table called 'Cohort'
#' @param cohortFilterType          How to filter records by cohort dates (PersonOnly, PersonDate, PersonDateTime)
#' @param cohortDateColumns         The cohort columns the period filter compares with, chosen by their data type (see `.resolveCohortDateColumns()`)
#' @param recordColumnTypes         The data types of the CDM date / datetime columns (`.detectRecordColumnTypes()`), or an empty list when unknown
#' @param datetimeTimeZone          Time zone for BigQuery TIMESTAMP / DATETIME conversions in the cohort period filter
#' @param nullDatetimeRecords       In PersonDateTime mode, how records with a NULL datetime are filtered: "matchOnDate" (compare the record date with the cohort date) or "exclude". See `.buildCohortPeriodFilter()`.
#' @param cdmVersion                The CDM version (e.g., "5.3", "5.4")
#' @param outputFolder              The folder to output logs and SQL files to
#' @param sqlOnlyUnionCount         (OPTIONAL) How many SQL commands to union before inserting them into output table (speeds processing when queries done in parallel). Default is 1.
#' @param sqlOnlyIncrementalInsert  (OPTIONAL) Boolean to determine whether insert check results and associated metadata into output table.  Default is FALSE (for backwards compatability to <= v2.2.0)
#' @param sqlOnly                   Should the SQLs be executed (FALSE) or just returned (TRUE)?
#' @param computeDrift              Whether to compute data drift metrics for numeric checks. Default TRUE.
#' @param minRegimeMonths           Minimum months required for a regime, enforced natively by changepoint.np during segmentation (minseglen). Default 3.
#' @param maxOriginPoolSize         Maximum size of the origin and current-regime reference pools of the drift analysis. A larger pool is replaced by a reproducibly-seeded random subsample. Pass `Inf` to disable capping. Default 500000.
#' @param resume                    Whether to resume from existing Andromeda cache files. Default TRUE.
#' @param driftMemoryBudgetBytes    Per-worker memory budget (bytes) for drift subsampling.
#' @param driftLogLevel             Verbosity of drift-computation log output ("quiet", "normal", or "verbose").
#'
#' @return A dataframe containing the check results or SQL queries (NULL if sqlOnlyIncrementalInsert is TRUE)
#'
#' @import magrittr
#'
#' @keywords internal
#'
.runCheck <- function(checkDescription,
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
                      driftLogLevel) {
  ParallelLogger::logInfo(sprintf("Processing check description: %s", checkDescription$checkName))

  # The stats checks return raw rows that are summarized in R, so they have no
  # violation counts to insert into the results table.
  if (sqlOnly && sqlOnlyIncrementalInsert &&
      checkDescription$sqlFile %in% c("numeric_stats.sql", "concept_stats.sql")) {
    ParallelLogger::logInfo(sprintf(
      "Skipping %s: it is not supported with sqlOnlyIncrementalInsert (its results are computed in R, not in SQL)",
      checkDescription$checkName))
    return(NULL)
  }

  filterExpression <- sprintf(
    "%sChecks %%>%% dplyr::filter(%s)",
    tolower(checkDescription$checkLevel),
    checkDescription$evaluationFilter
  )
  checks <- eval(parse(text = filterExpression))

  cohort <- length(cohortDefinitionId) > 0

  if (nrow(checks) > 0) {
    dfs <- apply(X = checks, MARGIN = 1, function(check) {
      # apply() turns the row into text with format(), which pads numbers to a
      # common width (e.g. "   -1", "  3004249"). Trim so values compare and
      # render exactly (e.g. the '-1' unit conditionals in the SQL templates).
      check <- trimws(check)
      columns <- lapply(names(check), function(c) {
        setNames(check[c], c)
      })

      # Get date columns for this table from configuration
      tableName <- check["cdmTableName"]
      dateColConfig <- .getDateColumns(tableName, cdmVersion)
      # The filter uses the columns' actual data types (.applyRecordColumnTypes)
      filterColConfig <- .applyRecordColumnTypes(dateColConfig, recordColumnTypes[[tolower(tableName)]])
      cohortCols <- .getCohortFilterColumns(filterColConfig, cohortFilterType, cohortDateColumns)

      # Cohort period filter for the check's records and for the person/visit
      # denominator. Visits are compared in the same mode (date or datetime)
      # as the check's records, so numerators and denominators match.
      applyPeriodFilter <- cohort && cohortFilterType != "PersonOnly"
      periodFilter <- .buildCohortPeriodFilter(filterColConfig, cohortCols$useDatetime, cohortDateColumns,
                                               nullDatetimeRecords, applyPeriodFilter,
                                               connectionDetails$dbms, datetimeTimeZone)
      visitColConfig <- .applyRecordColumnTypes(.getDateColumns("visit_occurrence", cdmVersion),
                                                recordColumnTypes[["visit_occurrence"]])
      visitPeriodFilter <- .buildCohortPeriodFilter(visitColConfig,
                                                    cohortCols$useDatetime && !is.na(visitColConfig$datetimeColumn) &&
                                                      !is.na(visitColConfig$endDatetimeColumn),
                                                    cohortDateColumns, nullDatetimeRecords, applyPeriodFilter,
                                                    connectionDetails$dbms, datetimeTimeZone)

      # The stats checks always select the table's date column, and the
      # concept plausibility checks use it for PersonDate / PersonDateTime
      # cohort filtering: without a Date_Columns.csv entry the SQL would be
      # invalid, so report a clear error for this check instead
      usesDateColumns <- checkDescription$sqlFile %in% c("numeric_stats.sql", "concept_stats.sql") ||
        (cohort && cohortFilterType != "PersonOnly" &&
          checkDescription$sqlFile %in% c("concept_plausible_value_low.sql", "concept_plausible_value_high.sql",
                                          "concept_plausible_unit_concept_ids.sql"))
      if (usesDateColumns && is.na(dateColConfig$dateColumn)) {
        msg <- sprintf(
          "Table %s is not listed in OMOP_CDMv%s_Date_Columns.csv, which %s needs for its date columns",
          tableName, cdmVersion, checkDescription$checkName)
        ParallelLogger::logError(msg)
        if (sqlOnly) {
          return(data.frame())
        }
        return(.recordResult(check = check, checkDescription = checkDescription, sql = "", error = msg))
      }

      # Decided here rather than in the SQL conditional, so SqlRender never
      # has to parse the filter text (which may contain &, ==, parentheses)
      additionalFilter <- if ("additionalSQLFilters" %in% names(check)) check[["additionalSQLFilters"]] else NA
      hasAdditionalSQLFilters <- !is.na(additionalFilter) && nzchar(additionalFilter) && additionalFilter != "NA"

      params <- c(
        list(dbms = connectionDetails$dbms),
        list(sqlFilename = checkDescription$sqlFile),
        list(packageName = "DataQualityDashboard"),
        list(warnOnMissingParameters = FALSE),
        list(cdmDatabaseSchema = cdmDatabaseSchema),
        list(cohortDatabaseSchema = cohortDatabaseSchema),
        list(cohortTableName = cohortTableName),
        list(cohortDefinitionId = cohortDefinitionId),
        list(cohortFilterType = cohortFilterType),
        list(vocabDatabaseSchema = vocabDatabaseSchema),
        list(cohort = cohort),
        list(dateColumn = ifelse(is.na(dateColConfig$dateColumn), "", dateColConfig$dateColumn)),
        list(datetimeColumn = ifelse(is.na(dateColConfig$datetimeColumn), dateColConfig$dateColumn, dateColConfig$datetimeColumn)),
        list(endDateColumn = ifelse(is.na(dateColConfig$endDateColumn), "", dateColConfig$endDateColumn)),
        list(endDatetimeColumn = ifelse(is.na(dateColConfig$endDatetimeColumn), "", dateColConfig$endDatetimeColumn)),
        cohortCols,
        list(nullDatetimeRecords = nullDatetimeRecords),
        list(cohortPeriodFilter = periodFilter$filter),
        list(dateFallbackFlag = periodFilter$flag),
        list(visitCohortPeriodFilter = visitPeriodFilter$filter),
        list(hasAdditionalSQLFilters = hasAdditionalSQLFilters),
        unlist(columns, recursive = FALSE)
      )

      sql <- do.call(SqlRender::loadRenderTranslateSql, params)

      # render the person/visit query
      patEncParams <- params
      patEncParams$sqlFilename <- "patient_and_encounter_stats.sql"
      patEncSql <- do.call(SqlRender::loadRenderTranslateSql, patEncParams)

      if (sqlOnly && sqlOnlyIncrementalInsert) {
        checkQuery <- .createSqlOnlyQueries(
          params,
          check,
          tableChecks,
          fieldChecks,
          conceptChecks,
          sql,
          connectionDetails,
          checkDescription
        )
        data.frame(query = checkQuery)
      } else if (sqlOnly) {
        write(x = sql, file = file.path(
          outputFolder,
          sprintf("%s.sql", checkDescription$checkName)
        ), append = TRUE)
        data.frame()
      } else {
        .processCheck(
          connection = connection,
          connectionDetails = connectionDetails,
          check = check,
          checkDescription = checkDescription,
          sql = sql,
          outputFolder = outputFolder,
          patEncSql = patEncSql,
          cdmVersion = cdmVersion,
          resume = resume,
          computeDrift = computeDrift,
          minRegimeMonths = minRegimeMonths,
          maxOriginPoolSize = maxOriginPoolSize,
          driftMemoryBudgetBytes = driftMemoryBudgetBytes,
          driftLogLevel = driftLogLevel
        )
      }
    })

    dfs <- do.call(rbind, dfs)

    if (sqlOnly && sqlOnlyIncrementalInsert) {
      sqlToUnion <- dfs$query
      if (length(sqlToUnion) > 0) {
        .writeSqlOnlyQueries(sqlToUnion, sqlOnlyUnionCount, resultsDatabaseSchema, writeTableName, connectionDetails$dbms, outputFolder, checkDescription)
        return(NULL)
      }
    } else {
      return(dfs)
    }
  } else {
    ParallelLogger::logWarn(paste0("Warning: Evaluation resulted in no checks: ", filterExpression))
    return(data.frame())
  }
}
