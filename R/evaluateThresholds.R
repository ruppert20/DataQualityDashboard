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

#' Internal function to evaluate the data quality checks against given thresholds.
#'
#' @param checkResults              A dataframe containing the results of the data quality checks
#' @param tableChecks               A dataframe containing the table checks
#' @param fieldChecks               A dataframe containing the field checks
#' @param conceptChecks             A dataframe containing the concept checks
#'
#' @return A dataframe with updated check results including pass/fail status and threshold values
#'
#' @keywords internal

.evaluateThresholds <- function(checkResults,
                                tableChecks,
                                fieldChecks,
                                conceptChecks) {
  
  # Short-circuit when the pipeline produced no result rows (e.g. every
  # selected check description filtered the threshold CSVs to zero rows).
  # `$<- 0` on a zero-row frame errors with "replacement has 1 row, data has
  # 0"; using [[<-]] with length-0 vectors attaches the expected columns in
  # the empty shape so downstream code can run.
  if (nrow(checkResults) == 0) {
    checkResults[["failed"]] <- integer(0)
    checkResults[["passed"]] <- integer(0)
    checkResults[["isError"]] <- integer(0)
    checkResults[["notApplicable"]] <- integer(0)
    checkResults[["notApplicableReason"]] <- character(0)
    checkResults[["thresholdValue"]] <- numeric(0)
    checkResults[["notesValue"]] <- character(0)
    return(checkResults)
  }

  checkResults$failed <- 0
  checkResults$passed <- 0
  checkResults$isError <- 0
  checkResults$notApplicable <- 0
  checkResults$notApplicableReason <- NA
  checkResults$thresholdValue <- NA
  checkResults$notesValue <- NA

  for (i in 1:nrow(checkResults)) {
    thresholdField <- sprintf("%sThreshold", checkResults[i, ]$checkName)
    notesField <- sprintf("%sNotes", checkResults[i, ]$checkName)

    # find if field exists -----------------------------------------------
    thresholdFieldExists <- eval(parse(
      text =
        sprintf(
          "'%s' %%in%% colnames(%sChecks)",
          thresholdField,
          tolower(checkResults[i, ]$checkLevel)
        )
    ))

    if (!thresholdFieldExists) {
      thresholdValue <- NA
      notesValue <- NA
    } else {
      if (checkResults[i, ]$checkLevel == "TABLE") {
        thresholdFilter <- sprintf(
          "tableChecks$%s[tableChecks$cdmTableName == '%s']",
          thresholdField, checkResults[i, ]$cdmTableName
        )
        notesFilter <- sprintf(
          "tableChecks$%s[tableChecks$cdmTableName == '%s']",
          notesField, checkResults[i, ]$cdmTableName
        )
      } else if (checkResults[i, ]$checkLevel == "FIELD") {
        thresholdFilter <- sprintf(
          "fieldChecks$%s[fieldChecks$cdmTableName == '%s' &
                                fieldChecks$cdmFieldName == '%s']",
          thresholdField,
          checkResults[i, ]$cdmTableName,
          checkResults[i, ]$cdmFieldName
        )
        notesFilter <- sprintf(
          "fieldChecks$%s[fieldChecks$cdmTableName == '%s' &
                                fieldChecks$cdmFieldName == '%s']",
          notesField,
          checkResults[i, ]$cdmTableName,
          checkResults[i, ]$cdmFieldName
        )
      }

      if (checkResults[i, ]$checkLevel == "CONCEPT") {
        thresholdValue <- .lookupConceptThreshold(
          conceptChecks = conceptChecks,
          column = thresholdField,
          cdmTableName = checkResults[i, ]$cdmTableName,
          cdmFieldName = checkResults[i, ]$cdmFieldName,
          conceptId = checkResults[i, ]$conceptId,
          unitConceptId = checkResults[i, ]$unitConceptId
        )
        notesValue <- .lookupConceptThreshold(
          conceptChecks = conceptChecks,
          column = notesField,
          cdmTableName = checkResults[i, ]$cdmTableName,
          cdmFieldName = checkResults[i, ]$cdmFieldName,
          conceptId = checkResults[i, ]$conceptId,
          unitConceptId = checkResults[i, ]$unitConceptId
        )
      } else {
        thresholdValue <- eval(parse(text = thresholdFilter))
        notesValue <- eval(parse(text = notesFilter))
      }

      # Handle zero-length results (no matching row found in threshold file)
      if (length(thresholdValue) == 0) {
        thresholdValue <- NA
      }
      if (length(notesValue) == 0) {
        notesValue <- NA
      }

      checkResults[i, ]$thresholdValue <- thresholdValue
      checkResults[i, ]$notesValue <- notesValue
    }

    if (!is.na(checkResults[i, ]$error)) {
      # Parse error message for missing table/field
      errorMsg <- checkResults[i, ]$error
      if (grepl("does not exist|missing|not found|invalid object name|invalid column name|ORA-00942|no such table|no such column", errorMsg, ignore.case = TRUE) &&
        (checkResults[i, ]$checkName == "cdmField" || checkResults[i, ]$checkName == "cdmTable")) {
        checkResults[i, ]$failed <- 1
        checkResults[i, ]$isError <- 0
      } else {
        checkResults[i, ]$isError <- 1
        checkResults[i, ]$failed <- 0
      }
    } else if (is.na(thresholdValue) | thresholdValue == 0) {
      # If no threshold, or threshold is 0%, then any violating records will cause this check to fail
      numViolated <- checkResults[i, "numViolatedRows"]
      if (length(numViolated) > 0 && !is.na(numViolated) && numViolated > 0) {
        checkResults[i, ]$failed <- 1
      }
    } else {
      pctViolated <- checkResults[i, "pctViolatedRows"]
      if (length(pctViolated) > 0 && !is.na(pctViolated) && pctViolated * 100 > thresholdValue) {
        checkResults[i, ]$failed <- 1
      }
    }
  }

  # Always run: it sets `passed`, and concept-level checks with an empty
  # denominator can be marked Not Applicable from their own row. Table/field
  # rules only apply when cdmTable, cdmField and measureValueCompleteness ran.
  checkResults <- .calculateNotApplicableStatus(checkResults)

  checkResults
}

#' Look up a value (e.g. a threshold or notes) for a concept-level check
#'
#' @description
#' Finds the concept threshold row(s) matching a check result and returns the
#' requested column. conceptId may be a single id or a comma-separated list; it
#' is compared as text with whitespace removed. unitConceptId is compared
#' numerically; when it is NA, only rows without a unit match.
#'
#' Several rows can share a key (for example one row carrying numericStats and
#' another carrying plausibleValueLow for the same concept set), so the first
#' non-missing value is returned.
#'
#' @param conceptChecks   A dataframe containing the concept checks
#' @param column          Name of the column to return (e.g. "plausibleValueLowThreshold")
#' @param cdmTableName    The CDM table name of the check
#' @param cdmFieldName    The CDM field name of the check
#' @param conceptId       The concept id, or comma-separated concept ids, of the check
#' @param unitConceptId   The unit concept id of the check, or NA
#'
#' @return The first non-missing value of `column` among matching rows, or NA
#'
#' @keywords internal
.lookupConceptThreshold <- function(conceptChecks,
                                    column,
                                    cdmTableName,
                                    cdmFieldName,
                                    conceptId,
                                    unitConceptId) {
  if (!column %in% colnames(conceptChecks)) {
    return(NA)
  }

  # Ids may arrive as numbers (readr reads a column of single ids as double)
  # or as text; format numbers without scientific notation so 2000000000 is
  # not compared as "2e+09"
  normalizeIds <- function(x) gsub("[[:space:]]", "", if (is.numeric(x)) .idToChar(x) else as.character(x))
  toUnit <- function(x) suppressWarnings(as.numeric(as.character(x)))

  unit <- toUnit(unitConceptId)
  rowUnits <- toUnit(conceptChecks$unitConceptId)

  unitMatch <- if (length(unit) == 0 || is.na(unit)) {
    is.na(rowUnits)
  } else {
    !is.na(rowUnits) & rowUnits == unit
  }

  matches <- toupper(conceptChecks$cdmTableName) == toupper(cdmTableName) &
    toupper(conceptChecks$cdmFieldName) == toupper(cdmFieldName) &
    normalizeIds(conceptChecks$conceptId) == normalizeIds(conceptId) &
    unitMatch
  matches[is.na(matches)] <- FALSE

  values <- conceptChecks[[column]][matches]
  values <- values[!is.na(values) & as.character(values) != ""]

  if (length(values) == 0) {
    return(NA)
  }
  values[[1]]
}
