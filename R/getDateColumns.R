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

#' Get date column configuration for a CDM table
#'
#' @param cdmTableName  The name of the CDM table (case-insensitive)
#' @param cdmVersion    The CDM version (e.g., "5.3", "5.4")
#'
#' @return A list with dateColumn, datetimeColumn, endDateColumn, endDatetimeColumn, and hasEndDate
#'
#' @keywords internal
#'
.getDateColumns <- function(cdmTableName, cdmVersion = "5.4") {
  # Normalize table name to lowercase

  cdmTableName <- tolower(cdmTableName)

  # Build path to date columns CSV
  csvFile <- system.file(
    "csv",
    sprintf("OMOP_CDMv%s_Date_Columns.csv", cdmVersion),
    package = "DataQualityDashboard"
  )

  if (csvFile == "" || !file.exists(csvFile)) {
    stop(sprintf("Date columns configuration not found for CDM version %s", cdmVersion))
  }

  # Read the configuration
  dateConfig <- readr::read_csv(csvFile, show_col_types = FALSE)

  # Find the table (case-insensitive)
  tableRow <- dateConfig[tolower(dateConfig$cdmTableName) == cdmTableName, ]

  if (nrow(tableRow) == 0) {
    # Return NAs if table not found (caller can handle)
    return(list(
      cdmTableName = cdmTableName,
      dateColumn = NA_character_,
      datetimeColumn = NA_character_,
      endDateColumn = NA_character_,
      endDatetimeColumn = NA_character_,
      hasEndDate = FALSE
    ))
  }

  # Extract values, converting empty strings to NA
  dateColumn <- tableRow$dateColumn[1]
  datetimeColumn <- tableRow$datetimeColumn[1]
  endDateColumn <- tableRow$endDateColumn[1]
  endDatetimeColumn <- tableRow$endDatetimeColumn[1]

  # Handle empty strings
  if (!is.na(dateColumn) && dateColumn == "") dateColumn <- NA_character_
  if (!is.na(datetimeColumn) && datetimeColumn == "") datetimeColumn <- NA_character_
  if (!is.na(endDateColumn) && endDateColumn == "") endDateColumn <- NA_character_
  if (!is.na(endDatetimeColumn) && endDatetimeColumn == "") endDatetimeColumn <- NA_character_

  list(
    cdmTableName = cdmTableName,
    dateColumn = dateColumn,
    datetimeColumn = datetimeColumn,
    endDateColumn = endDateColumn,
    endDatetimeColumn = endDatetimeColumn,
    hasEndDate = !is.na(endDateColumn)
  )
}

#' Get the preferred datetime column for a CDM table
#'
#' Returns the datetime column if available, otherwise the date column.
#'
#' @param cdmTableName  The name of the CDM table (case-insensitive)
#' @param cdmVersion    The CDM version (e.g., "5.3", "5.4")
#' @param preferDatetime Whether to prefer datetime over date columns (default TRUE)
#'
#' @return The column name to use for datetime filtering
#'
#' @keywords internal
#'
.getPreferredDatetimeColumn <- function(cdmTableName, cdmVersion = "5.4", preferDatetime = TRUE) {
  cols <- .getDateColumns(cdmTableName, cdmVersion)

  if (preferDatetime && !is.na(cols$datetimeColumn)) {
    return(cols$datetimeColumn)
  }

  if (!is.na(cols$dateColumn)) {
    return(cols$dateColumn)
  }

  # Fallback - should not happen for valid CDM tables
  NA_character_
}

#' Choose the record and cohort columns used by the cohort period filter
#'
#' Datetime mode applies when `cohortFilterType` is "PersonDateTime", the
#' cohort table has `cohort_start_datetime` / `cohort_end_datetime`, and the
#' CDM table has a datetime column (and an end datetime column if it has an
#' end date): records are compared on their start (and, when the table has
#' one, end) datetime against the cohort datetimes.
#' Otherwise (PersonDate, or PersonDateTime when either side lacks datetimes)
#' records are compared on their start/end dates against the cohort dates.
#' Date and datetime values are never mixed in one comparison, and no time of
#' day is assumed for date-only values.
#'
#' @param dateColConfig      The list returned by `.getDateColumns()`
#' @param cohortFilterType   "PersonOnly", "PersonDate" or "PersonDateTime"
#' @param cohortHasDatetime  Whether the cohort table has datetime columns
#'
#' @return A list with recordStartColumn, recordEndColumn ("" when the table
#'   has no end column for the chosen mode), cohortStartColumn,
#'   cohortEndColumn and useDatetime
#'
#' @keywords internal
#'
.getCohortFilterColumns <- function(dateColConfig, cohortFilterType, cohortHasDatetime) {
  blankIfNa <- function(x) if (length(x) == 0 || is.na(x)) "" else x
  useDatetime <- identical(cohortFilterType, "PersonDateTime") &&
    isTRUE(cohortHasDatetime) &&
    !is.na(dateColConfig$datetimeColumn) &&
    # an end date without a matching end datetime cannot be compared in datetime mode
    !(!is.na(dateColConfig$endDateColumn) && is.na(dateColConfig$endDatetimeColumn))
  if (useDatetime) {
    list(
      recordStartColumn = dateColConfig$datetimeColumn,
      recordEndColumn = blankIfNa(dateColConfig$endDatetimeColumn),
      cohortStartColumn = "cohort_start_datetime",
      cohortEndColumn = "cohort_end_datetime",
      useDatetime = TRUE
    )
  } else {
    list(
      recordStartColumn = blankIfNa(dateColConfig$dateColumn),
      recordEndColumn = blankIfNa(dateColConfig$endDateColumn),
      cohortStartColumn = "cohort_start_date",
      cohortEndColumn = "cohort_end_date",
      useDatetime = FALSE
    )
  }
}

#' Decide whether the cohort table supports datetime filtering
#'
#' Datetime mode is used only when the cohort table has both
#' `cohort_start_datetime` and `cohort_end_datetime` columns and every row of
#' the requested cohort has both values populated. A cohort whose datetimes
#' are missing for some rows would otherwise silently drop those rows'
#' records, because comparisons against NULL are never true. Otherwise the
#' date columns are used and a warning reports why.
#'
#' @param connection            A DatabaseConnector connection
#' @param cohortDatabaseSchema  Schema of the cohort table
#' @param cohortTableName       Name of the cohort table
#' @param cohortDefinitionId    The cohort definition id
#'
#' @return TRUE to use datetime columns, FALSE to use date columns
#'
#' @keywords internal
#'
.detectCohortDatetime <- function(connection, cohortDatabaseSchema, cohortTableName, cohortDefinitionId) {
  cohortCols <- tryCatch(
    DatabaseConnector::dbListFields(
      conn = connection,
      name = cohortTableName,
      databaseSchema = cohortDatabaseSchema
    ),
    error = function(e) {
      ParallelLogger::logWarn(sprintf("Could not get cohort table columns: %s", e$message))
      character(0)
    }
  )
  if (!all(c("cohort_start_datetime", "cohort_end_datetime") %in% tolower(cohortCols))) {
    ParallelLogger::logWarn(paste(
      "cohortFilterType = 'PersonDateTime' but the cohort table has no cohort_start_datetime /",
      "cohort_end_datetime columns; records are filtered on cohort_start_date / cohort_end_date instead."
    ))
    return(FALSE)
  }

  counts <- tryCatch(
    DatabaseConnector::renderTranslateQuerySql(
      connection = connection,
      sql = "SELECT COUNT_BIG(*) AS n_rows,
               COUNT_BIG(cohort_start_datetime) AS n_start_datetime,
               COUNT_BIG(cohort_end_datetime) AS n_end_datetime
             FROM @cohort_database_schema.@cohort_table
             WHERE cohort_definition_id IN (@cohort_definition_id);",
      cohort_database_schema = cohortDatabaseSchema,
      cohort_table = cohortTableName,
      cohort_definition_id = paste(cohortDefinitionId, collapse = ", "),
      snakeCaseToCamelCase = TRUE
    ),
    error = function(e) {
      ParallelLogger::logWarn(sprintf("Could not count populated cohort datetimes: %s", e$message))
      NULL
    }
  )
  if (is.null(counts) || nrow(counts) == 0) {
    ParallelLogger::logWarn("Records are filtered on cohort_start_date / cohort_end_date.")
    return(FALSE)
  }
  nRows <- as.numeric(counts$nRows[1])
  nStart <- as.numeric(counts$nStartDatetime[1])
  nEnd <- as.numeric(counts$nEndDatetime[1])
  if (nRows == 0) {
    ParallelLogger::logWarn(sprintf(
      "Cohort %s has no rows in %s.%s; records are filtered on cohort dates.",
      paste(cohortDefinitionId, collapse = ", "), cohortDatabaseSchema, cohortTableName))
    return(FALSE)
  }
  if (nStart < nRows || nEnd < nRows) {
    ParallelLogger::logWarn(sprintf(paste(
      "cohortFilterType = 'PersonDateTime' but the cohort datetimes are not fully populated",
      "(%.0f rows; %.0f with cohort_start_datetime, %.0f with cohort_end_datetime);",
      "records are filtered on cohort_start_date / cohort_end_date instead."),
      nRows, nStart, nEnd))
    return(FALSE)
  }
  ParallelLogger::logInfo(sprintf(
    "Cohort datetimes populated for all %.0f cohort rows; records are filtered on start/end datetimes.", nRows))
  TRUE
}
