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

#' Write DQD results to json
#'
#' @param result           A DQD results object (list)
#' @param outputFolder     The output folder
#' @param outputFile       The output filename
#'
#' @return NULL (writes results to JSON file)
#'
#' @keywords internal

.writeResultsToJson <- function(result,
                                outputFolder,
                                outputFile) {
  resultJson <- jsonlite::toJSON(result)

  resultFilename <- file.path(outputFolder, outputFile)
  result$outputFile <- outputFile

  ParallelLogger::logInfo(sprintf("Writing results to file: %s", resultFilename))
  write(resultJson, file = resultFilename)
}

#' Widths of the VARCHAR columns of the results table
#'
#' Read from `result_dataframe_ddl.sql` so they always match the table that
#' is created.
#'
#' @return A named integer vector: column name (snake case) -> width
#'
#' @keywords internal
.resultsTableWidths <- function() {
  ddlFile <- system.file("sql", "sql_server", "result_dataframe_ddl.sql", package = "DataQualityDashboard")
  ddl <- readLines(ddlFile, warn = FALSE)
  m <- regmatches(ddl, regexec("^\\s*([A-Za-z_]+)\\s+VARCHAR\\((\\d+)\\)", ddl, ignore.case = TRUE))
  m <- Filter(function(x) length(x) == 3, m)
  stats::setNames(as.integer(vapply(m, `[`, "", 3)), tolower(vapply(m, `[`, "", 2)))
}

#' Truncate a string to a byte width, appending a suffix
#'
#' @param x      A single string longer than `width`
#' @param width  Maximum width in bytes
#' @param suffix Text appended after the kept prefix (counted in the width)
#'
#' @return The truncated string
#'
#' @keywords internal
.truncateString <- function(x, width, suffix) {
  keep <- max(0, width - nchar(suffix, type = "bytes"))
  out <- substr(x, 1, keep)
  # non-ASCII characters take more than one byte; trim until the bytes fit
  while (nchar(out, type = "bytes") > keep && nchar(out) > 0) {
    out <- substr(out, 1, nchar(out) - 1)
  }
  paste0(out, suffix)
}

#' Truncate check results to the widths of the results table
#'
#' Values longer than their results-table column are shortened so the upload
#' does not fail or get silently cut by the database. Text columns end in
#' "..."; `checkid` keeps a prefix, then "_", a 32-character hash of the full
#' id and "...", so truncated ids stay unique and can be matched to the full id
#' in the local JSON / CSV results, which are not affected.
#'
#' @param checkResults A data frame of check results, with camelCase or
#'                     snake_case column names
#'
#' @return The data frame with over-long values truncated
#'
#' @keywords internal
.truncateForResultsTable <- function(checkResults) {
  widths <- .resultsTableWidths()
  marker <- "..."
  for (col in colnames(checkResults)) {
    key <- if (col %in% c("checkId", "checkid")) "checkid" else SqlRender::camelCaseToSnakeCase(col)
    if (!key %in% names(widths) || !is.character(checkResults[[col]])) next
    width <- widths[[key]]
    x <- checkResults[[col]]
    over <- which(!is.na(x) & nchar(x, type = "bytes") > width)
    if (length(over) == 0) next
    x[over] <- vapply(x[over], function(v) {
      if (key == "checkid") {
        .truncateString(v, width, paste0("_", rlang::hash(v), marker))
      } else {
        .truncateString(v, width, marker)
      }
    }, character(1), USE.NAMES = FALSE)
    checkResults[[col]] <- x
    ParallelLogger::logInfo(sprintf(
      "Truncated %d value(s) of %s to the results table width (%d); the local results keep the full values",
      length(over), key, width))
  }
  checkResults
}

#' Internal function to write the check results to a table in the database. Requires write access to the database
#'
#' @param connectionDetails         A connectionDetails object for connecting to the CDM database
#' @param resultsDatabaseSchema     The fully qualified database name of the results schema
#' @param checkResults              A dataframe containing the fully summarized data quality check results
#' @param writeTableName            The name of the table to be written to the database. Default is "dqdashboard_results".
#' @param cohortDefinitionId        (OPTIONAL) The cohort definition id for the cohort you wish to run the DQD on. The package assumes a standard OHDSI cohort table called 'Cohort'
#'                                  with the fields cohort_definition_id and subject_id.
#'
#' @return NULL (writes results to database table)
#'
#' @keywords internal

.writeResultsToTable <- function(connectionDetails,
                                 resultsDatabaseSchema,
                                 checkResults,
                                 writeTableName,
                                 cohortDefinitionId) {
  connection <- DatabaseConnector::connect(connectionDetails = connectionDetails)
  on.exit(DatabaseConnector::disconnect(connection = connection))

  if (length(cohortDefinitionId) > 0) {
    unqualifiedTableName <- sprintf("%s_%s", writeTableName, cohortDefinitionId)
  } else {
    unqualifiedTableName <- writeTableName
  }
  tableName <- sprintf("%s.%s", resultsDatabaseSchema, unqualifiedTableName)

  ParallelLogger::logInfo(sprintf("Writing results to table %s", tableName))

  ddl <- SqlRender::loadRenderTranslateSql(
    sqlFilename = "result_dataframe_ddl.sql",
    packageName = "DataQualityDashboard",
    tableName = tableName,
    dbms = connectionDetails$dbms
  )

  DatabaseConnector::executeSql(
    connection = connection,
    sql = ddl,
    progressBar = TRUE
  )

  # convert column names to snake case, omitting the checkId column,
  # which has no underscore in the results table DDL
  for (i in seq_len(ncol(checkResults))) {
    if (colnames(checkResults)[i] == "checkId") {
      colnames(checkResults)[i] <- tolower(colnames(checkResults)[i])
    } else {
      colnames(checkResults)[i] <- SqlRender::camelCaseToSnakeCase(colnames(checkResults)[i])
    }
  }

  # Shorten values to the table's column widths; this changes only the copy
  # being uploaded, not the caller's results (JSON / CSV keep full values)
  checkResults <- .truncateForResultsTable(checkResults)

  tryCatch(
    expr = {
      DatabaseConnector::insertTable(
        # schema and table passed separately: a dotted tableName is taken
        # literally on some platforms (e.g. DuckDB creates a table named
        # "schema.table" instead of inserting into the one created above)
        connection = connection, databaseSchema = resultsDatabaseSchema,
        tableName = unqualifiedTableName, data = checkResults,
        dropTableIfExists = FALSE, createTable = FALSE, tempTable = FALSE
      )
      ParallelLogger::logInfo("Finished writing table")
    },
    error = function(e) {
      warning(sprintf("Writing table failed: %s", e$message))
      ParallelLogger::logError(sprintf("Writing table failed: %s", e$message))
    }
  )
}

#' Internal function to write the check results to a csv file.
#'
#' @param checkResults              A dataframe containing the fully summarized data quality check results
#' @param csvPath                   The path where the csv file should be written
#' @param columns                   The columns to be included in the csv file. Default is all columns in the checkResults dataframe.
#' @param delimiter                 The delimiter for the file. Default is comma.
#'
#' @return NULL (writes results to CSV file)
#'
#' @keywords internal

.writeResultsToCsv <- function(checkResults,
                               csvPath,
                               columns = c(
                                 "checkId", "failed", "passed",
                                 "isError", "notApplicable",
                                 "checkName", "checkDescription",
                                 "thresholdValue", "notesValue",
                                 "checkLevel", "category",
                                 "subcategory", "context",
                                 "checkLevel", "cdmTableName",
                                 "cdmFieldName", "conceptId",
                                 "unitConceptId", "numViolatedRows",
                                 "pctViolatedRows", "numDenominatorRows",
                                 "executionTime", "notApplicableReason",
                                 "error", "queryText"
                               ),
                               delimiter = ",") {
  tryCatch(
    expr = {
      ParallelLogger::logInfo(sprintf("Writing results to CSV file %s", csvPath))
      columns <- intersect(union(c("checkId", "failed", "passed", "isError", "notApplicable"), columns), colnames(checkResults))
      if (is.element("queryText", columns)) {
        checkResults$queryText <- stringr::str_replace_all(checkResults$queryText, "\n", " ")
        checkResults$queryText <- stringr::str_replace_all(checkResults$queryText, "\r", " ")
        checkResults$queryText <- stringr::str_replace_all(checkResults$queryText, "\t", " ")
      }
      if (is.element("error", columns)) {
        checkResults$error <- stringr::str_replace_all(checkResults$error, "\n", " ")
        checkResults$error <- stringr::str_replace_all(checkResults$error, "\r", " ")
        checkResults$error <- stringr::str_replace_all(checkResults$error, "\t", " ")
      }
      write.table(dplyr::select(checkResults, all_of(columns)), file = csvPath, sep = delimiter, row.names = FALSE, na = "")
      ParallelLogger::logInfo("Finished writing to CSV file")
    },
    error = function(e) {
      ParallelLogger::logError(sprintf("Writing to CSV file failed: %s", e$message))
    }
  )
}
