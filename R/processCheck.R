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

#' Calculate the statistical mode of a numeric vector.
#'
#' @param x A numeric vector.
#'
#' @return The most-frequent value in `x`, or `NA` if `x` is empty.
#'
#' @keywords internal
calculate_mode <- function(x) {
  tbl <- table(x)
  if (length(tbl) == 0) {
    return(NA)
  }
  modes <- tbl == max(tbl)
  as.numeric(names(modes)[which.max(modes)])
}

#' Normalize a concept name for use in file names and output labels
#'
#' Runs of characters other than letters, digits and underscores (spaces,
#' hyphens, slashes, ...) become a single underscore, and leading/trailing
#' underscores are removed. A missing or empty name becomes "concept".
#'
#' @param x A concept name
#'
#' @return A character string safe for file names
#'
#' @keywords internal
.normalizeName <- function(x) {
  x <- trimws(as.character(x)[1])
  if (length(x) == 0 || is.na(x) || x %in% c("", "NA")) {
    return("concept")
  }
  x <- gsub("[^A-Za-z0-9_]+", "_", x)
  x <- gsub("_+", "_", x)
  x <- gsub("^_|_$", "", x)
  if (x == "") "concept" else x
}

#' The unit a stats check filters on, or NA when it uses all units
#'
#' Mirrors numeric_stats.sql: an empty, NA or -1 unitConceptId applies no unit
#' filter.
#'
#' @param unitConceptId The unitConceptId value of a check row
#'
#' @return The unit concept id as a character string, or NA
#'
#' @keywords internal
.statsUnitFilter <- function(unitConceptId) {
  u <- trimws(as.character(unitConceptId)[1])
  if (length(u) == 0 || is.na(u) || u %in% c("", "NA", "-1")) {
    return(NA_character_)
  }
  u
}

#' Label of a stats check's concept set: "<conceptName>_<cdmTable>"
#'
#' @param conceptName  The conceptName of the check row
#' @param cdmTableName The cdmTableName of the check row
#'
#' @return The normalized label, used for the pooled "<label>_overall" rows
#'
#' @keywords internal
.statsBucketName <- function(conceptName, cdmTableName) {
  paste(.normalizeName(conceptName), tolower(trimws(as.character(cdmTableName)[1])), sep = "_")
}

#' File stem of a stats check's cache and CSV outputs
#'
#' "<conceptName>_<cdmTable>_<checkName>", plus "_unit<id>" when the row
#' filters on a unit (digits only; a list such as "8840, 8876" becomes
#' "_unit8840_8876").
#'
#' @param conceptName   The conceptName of the check row
#' @param cdmTableName  The cdmTableName of the check row
#' @param checkName     The DQ check name (numericStats or conceptStats)
#' @param unitConceptId The unitConceptId of the check row
#'
#' @return The file stem (without folder or extension)
#'
#' @keywords internal
.statsFileStem <- function(conceptName, cdmTableName, checkName, unitConceptId = NA) {
  stem <- paste(.statsBucketName(conceptName, cdmTableName), checkName, sep = "_")
  unit <- .statsUnitFilter(unitConceptId)
  if (!is.na(unit)) {
    unitPart <- gsub("^_+|_+$", "", gsub("[^0-9]+", "_", unit))
    stem <- paste0(stem, "_unit", if (nzchar(unitPart)) unitPart else "other")
  }
  stem
}

#' Stop if two stats-check rows would write to the same files
#'
#' numericStats / conceptStats rows are cached and written under
#' `.statsFileStem()`. Two rows with the same (normalized, case-insensitive)
#' conceptName, table and unit filter would otherwise reuse each other's
#' Andromeda cache and
#' overwrite each other's CSVs, so they are reported before any query runs.
#'
#' @param checkDescriptionsDf The check descriptions selected for this run
#' @param conceptChecks       The concept-level threshold rows
#'
#' @return Invisibly TRUE; stops with the colliding rows otherwise
#'
#' @keywords internal
.checkStatsFileStems <- function(checkDescriptionsDf, conceptChecks) {
  statsDescriptions <- checkDescriptionsDf[
    checkDescriptionsDf$checkLevel == "CONCEPT" &
      checkDescriptionsDf$sqlFile %in% c("numeric_stats.sql", "concept_stats.sql"), ,
    drop = FALSE
  ]
  problems <- character(0)
  for (i in seq_len(nrow(statsDescriptions))) {
    desc <- statsDescriptions[i, ]
    rows <- eval(parse(text = sprintf("conceptChecks %%>%% dplyr::filter(%s)", desc$evaluationFilter)))
    if (nrow(rows) == 0) next
    stems <- vapply(seq_len(nrow(rows)), function(j) {
      .statsFileStem(rows$conceptName[j], rows$cdmTableName[j], desc$checkName, rows$unitConceptId[j])
    }, character(1))
    # Compared case-insensitively: on macOS and Windows file names ignore
    # case, so "HR_..." and "hr_..." would be the same files
    keys <- tolower(stems)
    for (key in unique(keys[duplicated(keys)])) {
      hits <- which(keys == key)
      stem <- stems[hits[1]]
      problems <- c(problems, sprintf(
        "  %s: conceptName %s", stem,
        paste(sprintf("'%s' (%s, unit %s)", rows$conceptName[hits], rows$cdmTableName[hits],
                      ifelse(is.na(rows$unitConceptId[hits]), "none", rows$unitConceptId[hits])),
              collapse = " / ")))
    }
  }
  if (length(problems) > 0) {
    stop(paste(c(
      "These numericStats/conceptStats rows of the concept-level threshold file would write to the same output files.",
      "Give each a distinct conceptName (names are compared ignoring case, after replacing characters other than letters, digits and _ with _):",
      problems), collapse = "\n"))
  }
  invisible(TRUE)
}

#' Percentage rounded to 2 decimals, NA when the denominator is 0 or missing
#'
#' @param numerator   Count of persons or visits with a record
#' @param denominator Persons or visits in VISIT_OCCURRENCE for the population
#'
#' @return The percentage, or NA
#'
#' @keywords internal
.pct <- function(numerator, denominator) {
  if (length(denominator) == 0 || is.na(denominator) || denominator == 0) {
    return(NA_real_)
  }
  round(numerator / denominator * 100, 2)
}

#' Count of records matched to the cohort period on their date
#'
#' Sums the 1 / 0 `date_fallback_match` flag returned by the numericStats
#' and conceptStats queries (see `.buildCohortPeriodFilter()`). NA when the
#' flag is absent, e.g. a query result cached before the flag was added.
#'
#' @param flag The `date_fallback_match` column
#'
#' @return The count, or NA
#'
#' @keywords internal
.dateFallbackCount <- function(flag) {
  if (length(flag) == 0 || all(is.na(flag))) {
    return(NA_real_)
  }
  sum(as.numeric(flag), na.rm = TRUE)
}

#' Concept ids as plain-integer strings
#'
#' Converts id columns to character without scientific notation
#' (as.character(2e9) gives "2e+09"); NA stays NA.
#'
#' @param x A numeric, integer or character vector of ids
#'
#' @return A character vector
#'
#' @keywords internal
.idToChar <- function(x) {
  if (is.character(x)) {
    return(x)
  }
  out <- rep(NA_character_, length(x))
  ok <- !is.na(x)
  out[ok] <- sprintf("%.0f", as.numeric(x[ok]))
  out
}

#' Flatten a possibly chained condition into a single-line message.
#'
#' rlang and dplyr wrap errors so that conditionMessage() returns only the
#' outermost frame (e.g. "In argument: `month = format(...)`") while the actual
#' cause is held in $parent. Logging only the outer message discards the reason
#' the check failed. Walks the whole chain and collapses it onto one line so it
#' stays readable in the tab-delimited ParallelLogger output.
#'
#' @param e   A condition object
#'
#' @return A single-line character string containing the full cause chain
#'
#' @keywords internal
#'
.flattenConditionMessage <- function(e) {
  msgs <- character(0)
  cnd <- e
  while (inherits(cnd, "condition")) {
    msg <- tryCatch(conditionMessage(cnd), error = function(...) NULL)
    if (length(msg) > 0 && any(nzchar(msg))) {
      msg <- trimws(gsub("\\s+", " ", paste(msg, collapse = " ")))
      # conditionMessage() on an rlang error already renders the whole chain, so
      # only append a parent that adds something the outer message did not say
      if (nzchar(msg) && !any(grepl(msg, msgs, fixed = TRUE))) {
        msgs <- c(msgs, msg)
      }
    }
    cnd <- cnd$parent
  }
  if (length(msgs) == 0) {
    return("<no condition message>")
  }
  paste(msgs, collapse = " Caused by: ")
}

#' Internal function to send the fully qualified sql to the database and return
#' the numerical result.
#'
#' @param connection                A connection for connecting to the CDM database using the DatabaseConnector::connect(connectionDetails) function.
#' @param connectionDetails         A connectionDetails object for connecting to the CDM database.
#' @param check                     The data quality check
#' @param checkDescription          The description of the data quality check
#' @param sql                       The fully qualified sql for the data quality check
#' @param outputFolder              The folder to output logs and SQL files to.
#' @param patEncSql                 The SQL for patient and encounter statistics
#' @param cdmVersion                The CDM version (e.g., "5.3", "5.4")
#' @param resume                    If TRUE and a per-check Andromeda cache file already exists at `<baseFilePath>.andromeda`, load it and skip re-running the SQL query. If FALSE, or if no cache file is present, run the query and (re)write the cache. Cached Andromeda files are keyed only by file name (`<conceptName>_<cdmTable>_<checkName>[_unit<id>]`); after changing the SQL, concept set, cohort or filters of a check, delete the corresponding `.andromeda` file to avoid loading stale results.
#' @param computeDrift              Whether to run the temporal drift extension on numeric checks. Default TRUE.
#' @param minRegimeMonths           Minimum months required for a regime, enforced natively by changepoint.np during segmentation (minseglen). Default 3.
#' @param maxOriginPoolSize         Maximum size of the origin and current-regime reference pools of the drift analysis; see `.computeDrift` for details. Default 500000.
#' @param driftMemoryBudgetBytes    Per-worker memory budget (in bytes) used to decide when to subsample large months.
#' @param driftLogLevel             Verbosity of drift-computation log output: "quiet" (concept summary + errors only), "normal" (default; all phase logs), or "verbose".
#'
#' @return A dataframe containing the check results
#'
#' @importFrom stats mad median quantile sd
#' @importFrom utils write.csv
#'
#' @keywords internal
.processCheck <- function(connection,
                          connectionDetails,
                          check,
                          checkDescription,
                          sql,
                          outputFolder,
                          patEncSql,
                          cdmVersion,
                          resume,
                          computeDrift,
                          minRegimeMonths,
                          maxOriginPoolSize,
                          driftMemoryBudgetBytes,
                          driftLogLevel) {
  singleThreaded <- TRUE
  start <- Sys.time()
  if (is.null(connection)) {
    singleThreaded <- FALSE
    connection <- DatabaseConnector::connect(connectionDetails = connectionDetails)
    on.exit(DatabaseConnector::disconnect(connection = connection))
  }

  errorReportFile <- file.path(
    outputFolder, "errors",
    sprintf(
      "%s_%s_%s_%s.txt",
      checkDescription$checkLevel,
      checkDescription$checkName,
      check["cdmTableName"],
      check["cdmFieldName"]
    )
  )
  tryCatch(
    expr = {
      if (singleThreaded) {
        if (.needsAutoCommit(connectionDetails = connectionDetails, connection = connection)) {
          rJava::.jcall(connection@jConnection, "V", "setAutoCommit", TRUE)
        }
      }
      # Extension-check branch: numeric-stats, value-as-concept-stats, and
      # concept-census checks tag their SQL with the sentinel XXXSAVE_FULL_RESULTXXX
      # so that the full query result is materialised into an Andromeda cache
      # file, aggregated in R, and (for numeric checks) fed to the drift
      # extension. Other checks fall through to the plain violation-count path
      # in the `else` block below.
      if (grepl('XXXSAVE_FULL_RESULTXXX', sql, TRUE)) {

        # Person / encounter denominators for the check's cohort, used to
        # compute percent_patients and percent_visits downstream.
        patEncResult <- DatabaseConnector::querySql(
                                                    connection = connection, sql = patEncSql,
                                                    errorReportFile = errorReportFile,
                                                    snakeCaseToCamelCase = TRUE
      )
        personsDenominator <- as.numeric(patEncResult$persons[1])
        visitsDenominator <- as.numeric(patEncResult$encounters[1])
        if (isTRUE(personsDenominator == 0) || isTRUE(visitsDenominator == 0)) {
          ParallelLogger::logWarn(sprintf(paste(
            "[Check: %s] [CDM Table: %s] VISIT_OCCURRENCE gives %s persons and %s visits for this",
            "check's population; percent_patients / percent_visits are written as NA.",
            "In PersonDateTime mode with nullDatetimeRecords = 'exclude', visits with a NULL visit_start_datetime are excluded."),
            checkDescription$checkName, check["cdmTableName"], personsDenominator, visitsDenominator))
        }

        # check_name (normalized "<conceptName>_<cdmTable>") labels the pooled
        # "<check_name>_overall" rows in the outputs; file_stem additionally
        # carries the DQ check name and, when the row filters on a unit, the
        # unit, so no two checks share an Andromeda cache or CSV outputs.
        # executeDqChecks() stops up front if two rows would still collide.
        check_name <- .statsBucketName(check["conceptName"], check["cdmTableName"])
        file_stem <- .statsFileStem(check["conceptName"], check["cdmTableName"],
                                    checkDescription$checkName, check["unitConceptId"])

        # define base file path
        baseFilePath <- file.path(outputFolder, file_stem)
        andromedaFile <- paste0(baseFilePath, ".andromeda")

        if (resume && file.exists(andromedaFile)) {
          # Reuse a previously materialised query result. Assumes the cache
          # matches the current SQL for this check; callers who change SQL
          # should delete the corresponding .andromeda file.
          ParallelLogger::logInfo(sprintf("Resuming %s from Andromeda", file_stem))
          andromedaObject <- Andromeda::loadAndromeda(andromedaFile)
        } else {
          ParallelLogger::logInfo(sprintf("Running %s Query", file_stem))

          # Stream query results into an Andromeda-backed table so the
          # working set never has to fit fully in R memory. `appendToTable`
          # is FALSE so a fresh table replaces any prior content.
          andromedaObject <- Andromeda::andromeda()

          DatabaseConnector::querySqlToAndromeda(
            connection = connection,
            sql = sql,
            andromeda = andromedaObject,
            andromedaTableName = "query_result",
            errorReportFile = errorReportFile,
            snakeCaseToCamelCase = FALSE,
            appendToTable = FALSE
          )

          # Some platforms (e.g. Oracle, Snowflake) return upper-case column
          # names. Lowercase only the result's column names so they match the
          # unquoted references in the dplyr chains below (value_as_number,
          # person_id, measurement_date, ...); the SQL itself is sent as is,
          # so schema names and literals in additionalSQLFilters keep their case.
          resultColumns <- colnames(andromedaObject$query_result)
          if (!identical(resultColumns, tolower(resultColumns))) {
            andromedaObject$query_result <- andromedaObject$query_result %>%
              dplyr::rename_with(tolower)
          }

          # Persist to disk so a subsequent run with `resume = TRUE` can skip
          # the query. `maintainConnection = TRUE` keeps the returned
          # Andromeda object usable for the aggregations below.
          Andromeda::saveAndromeda(andromeda = andromedaObject,
                                  fileName = andromedaFile,
                                  maintainConnection = TRUE,
                                  overwrite = TRUE)
          ParallelLogger::logInfo(sprintf("  Query complete, data saved to Andromeda"))
        }
        on.exit(Andromeda::close(andromedaObject), add = TRUE)

        # Materialise the query result into an in-memory data frame for the
        # per-concept aggregations below. Some of the summary statistics
        # (quantile with R's default interpolation, `mad`, `calculate_mode`)
        # are computed R-side rather than in the backing store so their
        # semantics are portable across Andromeda backends and match the
        # behaviour of base R.
        ParallelLogger::logInfo(sprintf("Collecting data from Andromeda for %s", check_name))
        qData <- andromedaObject$query_result %>% dplyr::collect()
        # Ids as plain-integer strings, so large ids (e.g. 2000000000) are
        # never written in scientific notation and the synthetic "_overall"
        # labels share the column type
        for (idCol in intersect(c("measurement_concept_id", "unit_concept_id", "value_as_concept_id"), names(qData))) {
          qData[[idCol]] <- .idToChar(qData[[idCol]])
        }
        # A query result cached (resume = TRUE) before the date-fallback flag
        # existed has no date_fallback_match column: its counts are written as NA
        if (!"date_fallback_match" %in% names(qData)) {
          ParallelLogger::logWarn(sprintf(paste(
            "%s: the query result has no date_fallback_match column (Andromeda cache from an earlier",
            "version?); number_date_fallback / percent_date_fallback are written as NA. Delete %s to re-run the query."),
            file_stem, andromedaFile))
          qData$date_fallback_match <- rep(NA_integer_, nrow(qData))
        }
        rowCount <- nrow(qData)

        if (grepl('VALUE_AS_NUMBER_CHECK', sql, TRUE)){
          # calculate stats
          ParallelLogger::logInfo(sprintf("Calculating Numeric summary for %s", check_name))

          if (rowCount == 0) {
            ParallelLogger::logInfo(sprintf("No data found for %s, skipping stats calculation", check_name))
            qStats <- data.frame(
              measurement_concept_id = character(0),
              unit_concept_id = character(0),
              min = numeric(0),
              percentile_5 = numeric(0),
              percentile_25 = numeric(0),
              median = numeric(0),
              mean = numeric(0),
              mode = numeric(0),
              percentile_75 = numeric(0),
              percentile_95 = numeric(0),
              max = numeric(0),
              standard_deviation = numeric(0),
              median_absolute_deviation = numeric(0),
              number_of_measurements = integer(0),
              number_of_patients = integer(0),
              number_of_visits = integer(0),
              percent_patients = numeric(0),
              percent_visits = numeric(0),
              number_date_fallback = numeric(0),
              percent_date_fallback = numeric(0),
              percent_missing = numeric(0),
              min_date = as.Date(character(0)),
              max_date = as.Date(character(0))
            )
          } else {
            # Compute statistics in R (data already collected from Andromeda)
            qStats <- rbind(qData %>%
                            dplyr::group_by(measurement_concept_id, unit_concept_id) %>%
                            dplyr::summarise(
                              min = ifelse(all(is.na(value_as_number)), NA, min(value_as_number, na.rm = TRUE)),
                              percentile_5 = quantile(value_as_number, probs = 0.05, na.rm = TRUE),
                              percentile_25 = quantile(value_as_number, probs = 0.25, na.rm = TRUE),
                              median = median(value_as_number, na.rm = TRUE),
                              mean = mean(value_as_number, na.rm = TRUE),
                              mode = calculate_mode(value_as_number),
                              percentile_75 = quantile(value_as_number, probs = 0.75, na.rm = TRUE),
                              percentile_95 = quantile(value_as_number, probs = 0.95, na.rm = TRUE),
                              max = ifelse(all(is.na(value_as_number)), NA, max(value_as_number, na.rm = TRUE)),
                              standard_deviation = sd(value_as_number, na.rm = TRUE),
                              median_absolute_deviation = mad(value_as_number, na.rm = TRUE),
                              number_of_measurements = dplyr::n(),
                              number_of_patients = dplyr::n_distinct(person_id),
                              number_of_visits = dplyr::n_distinct(visit_occurrence_id, na.rm = TRUE),
                              percent_patients = .pct(dplyr::n_distinct(person_id), personsDenominator),
                              percent_visits = .pct(dplyr::n_distinct(visit_occurrence_id, na.rm = TRUE), visitsDenominator),
                              number_date_fallback = .dateFallbackCount(date_fallback_match),
                              percent_date_fallback = round(.dateFallbackCount(date_fallback_match) / dplyr::n() * 100, 2),
                              percent_missing = round(sum(is.na(value_as_number)) / dplyr::n() * 100, 2),
                              min_date = min(measurement_date),
                              max_date = max(measurement_date)
                            ) %>% dplyr::ungroup(), qData %>%
                            dplyr::group_by(unit_concept_id) %>%
                            dplyr::summarise(
                              min = ifelse(all(is.na(value_as_number)), NA, min(value_as_number, na.rm = TRUE)),
                              percentile_5 = quantile(value_as_number, probs = 0.05, na.rm = TRUE),
                              percentile_25 = quantile(value_as_number, probs = 0.25, na.rm = TRUE),
                              median = median(value_as_number, na.rm = TRUE),
                              mean = mean(value_as_number, na.rm = TRUE),
                              mode = calculate_mode(value_as_number),
                              percentile_75 = quantile(value_as_number, probs = 0.75, na.rm = TRUE),
                              percentile_95 = quantile(value_as_number, probs = 0.95, na.rm = TRUE),
                              max = ifelse(all(is.na(value_as_number)), NA, max(value_as_number, na.rm = TRUE)),
                              standard_deviation = sd(value_as_number, na.rm = TRUE),
                              median_absolute_deviation = mad(value_as_number, na.rm = TRUE),
                              number_of_measurements = dplyr::n(),
                              number_of_patients = dplyr::n_distinct(person_id),
                              number_of_visits = dplyr::n_distinct(visit_occurrence_id, na.rm = TRUE),
                              percent_patients = .pct(dplyr::n_distinct(person_id), personsDenominator),
                              percent_visits = .pct(dplyr::n_distinct(visit_occurrence_id, na.rm = TRUE), visitsDenominator),
                              number_date_fallback = .dateFallbackCount(date_fallback_match),
                              percent_date_fallback = round(.dateFallbackCount(date_fallback_match) / dplyr::n() * 100, 2),
                              percent_missing = round(sum(is.na(value_as_number)) / dplyr::n() * 100, 2),
                              min_date = min(measurement_date),
                              max_date = max(measurement_date)
                            ) %>% dplyr::ungroup() %>%
                            dplyr::mutate(measurement_concept_id=paste(check_name, "overall", sep='_')))

            # calculate value_as_concept stats
            ParallelLogger::logInfo(sprintf("Calculating Value as Concept summary for %s", check_name))
            write.csv(rbind(qData %>%
                            dplyr::group_by(measurement_concept_id, value_as_concept_id) %>%
                            dplyr::summarise(
                              number_of_measurements = dplyr::n(),
                              number_of_patients = dplyr::n_distinct(person_id),
                              number_of_visits = dplyr::n_distinct(visit_occurrence_id, na.rm = TRUE),
                              percent_patients = .pct(dplyr::n_distinct(person_id), personsDenominator),
                              percent_visits = .pct(dplyr::n_distinct(visit_occurrence_id, na.rm = TRUE), visitsDenominator),
                              number_date_fallback = .dateFallbackCount(date_fallback_match),
                              percent_date_fallback = round(.dateFallbackCount(date_fallback_match) / dplyr::n() * 100, 2),
                              min_date = min(measurement_date),
                              max_date = max(measurement_date)
                            ) %>% dplyr::ungroup() %>% dplyr::mutate(percent_missing = NA), qData %>%
                            dplyr::summarise(
                              number_of_measurements = dplyr::n(),
                              number_of_patients = dplyr::n_distinct(person_id),
                              number_of_visits = dplyr::n_distinct(visit_occurrence_id, na.rm = TRUE),
                              percent_patients = .pct(dplyr::n_distinct(person_id), personsDenominator),
                              percent_visits = .pct(dplyr::n_distinct(visit_occurrence_id, na.rm = TRUE), visitsDenominator),
                              number_date_fallback = .dateFallbackCount(date_fallback_match),
                              percent_date_fallback = round(.dateFallbackCount(date_fallback_match) / dplyr::n() * 100, 2),
                              percent_missing = round(sum(is.na(value_as_concept_id)) / dplyr::n() * 100, 2),
                              min_date = min(measurement_date),
                              max_date = max(measurement_date)
                            )%>%
                            dplyr::mutate(measurement_concept_id=paste(check_name, "overall", sep='_'), value_as_concept_id=NA)),
                        paste(baseFilePath, 'value_as_concept_stats.csv', sep='_'), row.names = FALSE)

            if (isTRUE(computeDrift)) {
              ParallelLogger::logInfo(sprintf("Computing data drift for %s", check_name))
              # Isolate drift warnings and errors from the outer tryCatch on
              # .processCheck. Without the local handler, a warning raised
              # inside the drift computation (for example the benign
              # "package built under R x.y.z" notice that some CRAN packages
              # emit on first lazy-load) would trigger the outer warning
              # handler and abort the whole check. Any real error is logged
              # here and swallowed so numeric-stats output for this check is
              # still produced.
              tryCatch(
                withCallingHandlers(
                  .computeDrift(qData = qData, baseFilePath = baseFilePath,
                                bucketName = check_name,
                                minRegimeMonths = minRegimeMonths,
                                maxOriginPoolSize = maxOriginPoolSize,
                                memoryBudgetBytes = driftMemoryBudgetBytes,
                                driftLogLevel = driftLogLevel),
                  warning = function(w) {
                    ParallelLogger::logInfo(sprintf(
                      "Drift (non-fatal) warning for %s: %s", check_name, w$message))
                    invokeRestart("muffleWarning")
                  }
                ),
                error = function(e) {
                  ParallelLogger::logWarn(sprintf(
                    "Drift computation failed for %s: %s",
                    check_name, conditionMessage(e)))
                }
              )
            }
          }
        } else if (grepl('CONCEPT_CENSUS_CHECK', sql, TRUE)){
          # calculate stats
          ParallelLogger::logInfo(sprintf("Calculating Concept summary for %s", check_name))

          if (rowCount == 0) {
            ParallelLogger::logInfo(sprintf("No data found for %s, skipping stats calculation", check_name))
            qStats <- data.frame(
              measurement_concept_id = character(0),
              number_of_measurements = integer(0),
              number_of_patients = integer(0),
              number_of_visits = integer(0),
              percent_patients = numeric(0),
              percent_visits = numeric(0),
              number_date_fallback = numeric(0),
              percent_date_fallback = numeric(0),
              min_date = as.Date(character(0)),
              max_date = as.Date(character(0))
            )
          } else {
            # Compute statistics in R (data already collected from Andromeda)
            qStats <- rbind(qData %>%
                            dplyr::group_by(measurement_concept_id) %>%
                            dplyr::summarise(
                              number_of_measurements = dplyr::n(),
                              number_of_patients = dplyr::n_distinct(person_id),
                              number_of_visits = dplyr::n_distinct(visit_occurrence_id, na.rm = TRUE),
                              percent_patients = .pct(dplyr::n_distinct(person_id), personsDenominator),
                              percent_visits = .pct(dplyr::n_distinct(visit_occurrence_id, na.rm = TRUE), visitsDenominator),
                              number_date_fallback = .dateFallbackCount(date_fallback_match),
                              percent_date_fallback = round(.dateFallbackCount(date_fallback_match) / dplyr::n() * 100, 2),
                              min_date = min(measurement_date),
                              max_date = max(measurement_date)
                            ) %>% dplyr::ungroup(), qData %>%
                            dplyr::summarise(
                              number_of_measurements = dplyr::n(),
                              number_of_patients = dplyr::n_distinct(person_id),
                              number_of_visits = dplyr::n_distinct(visit_occurrence_id, na.rm = TRUE),
                              percent_patients = .pct(dplyr::n_distinct(person_id), personsDenominator),
                              percent_visits = .pct(dplyr::n_distinct(visit_occurrence_id, na.rm = TRUE), visitsDenominator),
                              number_date_fallback = .dateFallbackCount(date_fallback_match),
                              percent_date_fallback = round(.dateFallbackCount(date_fallback_match) / dplyr::n() * 100, 2),
                              min_date = min(measurement_date),
                              max_date = max(measurement_date)
                            ) %>%
                            dplyr::mutate(measurement_concept_id=paste(check_name, "overall", sep='_')))
          }
        }

        # Only save files if we have data
        if (rowCount > 0) {
          # save results
          ParallelLogger::logInfo(sprintf("Saving %s Summary Files", check_name))
          if (grepl('VALUE_AS_CONCEPT_CHECK', sql, TRUE) | grepl('VALUE_AS_NUMBER_CHECK', sql, TRUE) | grepl('CONCEPT_CENSUS_CHECK', sql, TRUE)){
            write.csv(qStats, paste(baseFilePath, 'stats.csv', sep='_'), row.names = FALSE)
          }

          # Monthly time-stats aggregation runs against the Andromeda-backed
          # table rather than the in-memory `qData`. Calling format() on a
          # POSIXct column of the full row count would expand each timestamp
          # into an 11-component POSIXlt, which blows memory on the largest
          # concepts. Pushing the year/month derivation and the aggregation
          # down to the backing store returns only one row per group.
          timeQuery <- andromedaObject$query_result %>%
            dplyr::mutate(
              year = strftime(measurement_date, "%Y"),
              month = strftime(measurement_date, "%m")
            )

          if (grepl('VALUE_AS_NUMBER_CHECK', sql, TRUE)) {
            ParallelLogger::logInfo(sprintf("Calculating Numeric Time Stats for %s", check_name))
            # Standard deviation is derived from the two-pass formula in
            # terms of sum(x), sum(x*x), and n rather than a built-in `sd()`
            # so the whole aggregation runs in the backing store (whose
            # supported aggregate function set is a subset of R's). The
            # collected result is one row per (concept, unit, year, month).
            numeric_time_stats <- dplyr::bind_rows(
              timeQuery %>%
                dplyr::group_by(measurement_concept_id, unit_concept_id, year, month) %>%
                dplyr::summarise(
                  num_meas = dplyr::n(),
                  min = min(value_as_number, na.rm = TRUE),
                  mean = mean(value_as_number, na.rm = TRUE),
                  max = max(value_as_number, na.rm = TRUE),
                  sum_x = sum(value_as_number, na.rm = TRUE),
                  sum_xx = sum(value_as_number * value_as_number, na.rm = TRUE),
                  n_val = sum(as.integer(!is.na(value_as_number)), na.rm = TRUE)
                ) %>%
                dplyr::ungroup() %>%
                dplyr::collect() %>%
                # the overall rows below carry a synthetic character id, and
                # bind_rows() will not combine <double> with <character>
                dplyr::mutate(measurement_concept_id = .idToChar(measurement_concept_id)),
              timeQuery %>%
                dplyr::group_by(unit_concept_id, year, month) %>%
                dplyr::summarise(
                  num_meas = dplyr::n(),
                  min = min(value_as_number, na.rm = TRUE),
                  mean = mean(value_as_number, na.rm = TRUE),
                  max = max(value_as_number, na.rm = TRUE),
                  sum_x = sum(value_as_number, na.rm = TRUE),
                  sum_xx = sum(value_as_number * value_as_number, na.rm = TRUE),
                  n_val = sum(as.integer(!is.na(value_as_number)), na.rm = TRUE)
                ) %>%
                dplyr::ungroup() %>%
                dplyr::collect() %>%
                dplyr::mutate(measurement_concept_id = paste(check_name, "overall", sep = "_"))
            ) %>%
              dplyr::mutate(
                # pmax(., 0) guards against tiny negative values from floating-point
                # cancellation in sum_xx - sum_x^2/n
                standard_deviation = ifelse(
                  n_val > 1,
                  sqrt(pmax((sum_xx - (sum_x * sum_x) / n_val) / (n_val - 1), 0)),
                  NA_real_
                ),
                num_meas = as.integer(num_meas)
              ) %>%
              dplyr::mutate(unit_concept_id = .idToChar(unit_concept_id)) %>%
              dplyr::select(measurement_concept_id, unit_concept_id, year, month,
                            num_meas, min, mean, max, standard_deviation) %>%
              dplyr::arrange(measurement_concept_id, unit_concept_id, year, month) %>%
              as.data.frame()

            write.csv(numeric_time_stats, paste(baseFilePath, 'numeric_time_stats.csv', sep = '_'), row.names = FALSE)
          } else if (grepl('CONCEPT_CENSUS_CHECK', sql, TRUE)) {
            ParallelLogger::logInfo(sprintf("Calculating Concept Time Stats for %s", check_name))
            concept_time_stats <- timeQuery %>%
              dplyr::count(measurement_concept_id, year, month, name = "num_meas") %>%
              dplyr::arrange(measurement_concept_id, year, month) %>%
              dplyr::collect() %>%
              dplyr::mutate(measurement_concept_id = .idToChar(measurement_concept_id),
                            num_meas = as.integer(num_meas)) %>%
              as.data.frame()

            write.csv(concept_time_stats, paste(baseFilePath, 'concept_time_stats.csv', sep = '_'), row.names = FALSE)
          }
        }

        # create output to match expected output (match recordResult.R)
        result <- data.frame(
          numViolatedRows = 0,
          pctViolatedRows = 0,
          numDenominatorRows = 1
        )



      } else {
        result <- DatabaseConnector::querySql(
        connection = connection, sql = sql,
        errorReportFile = errorReportFile,
        snakeCaseToCamelCase = TRUE
      )
      }

      delta <- difftime(Sys.time(), start, units = "secs")
      return(.recordResult(
        result = result, check = check, checkDescription = checkDescription, sql = sql,
        executionTime = sprintf("%f %s", delta, attr(delta, "units"))
      ))
    },
    warning = function(w) {
      ParallelLogger::logWarn(sprintf(
        "[Level: %s] [Check: %s] [CDM Table: %s] [CDM Field: %s] %s",
        checkDescription$checkLevel,
        checkDescription$checkName,
        check["cdmTableName"],
        check["cdmFieldName"], w$message
      ))
      return(.recordResult(check = check, checkDescription = checkDescription, sql = sql, warning = w$message))
    },
    error = function(e) {
      errorMessage <- .flattenConditionMessage(e)
      ParallelLogger::logError(sprintf(
        "[Level: %s] [Check: %s] [CDM Table: %s] [CDM Field: %s] %s",
        checkDescription$checkLevel,
        checkDescription$checkName,
        check["cdmTableName"],
        check["cdmFieldName"], errorMessage
      ))
      return(.recordResult(check = check, checkDescription = checkDescription, sql = sql, error = errorMessage))
    }
  )
}

# Column names used unquoted in the dplyr pipelines of .processCheck (data
# masking); declared so R CMD check does not report them as undefined globals.
utils::globalVariables(c(
  "measurement_concept_id", "unit_concept_id", "value_as_number", "value_as_concept_id",
  "person_id", "visit_occurrence_id", "measurement_date", "year", "month",
  "n_val", "sum_x", "sum_xx", "num_meas", "standard_deviation"
))
