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
#' cohort table has usable datetimes (`useDatetime` of
#' `.resolveCohortDateColumns()`), and the CDM table has a datetime column
#' (and an end datetime column if it has an end date): records are compared
#' on their start (and, when the table has one, end) datetime against the
#' cohort datetimes.
#' Otherwise (PersonDate, or PersonDateTime when either side lacks datetimes)
#' records are compared on their start/end dates against the cohort dates.
#' Date and datetime values are never mixed in one comparison, and no time of
#' day is assumed for date-only values. How a record with a NULL datetime is
#' handled in datetime mode is decided by `.buildCohortPeriodFilter()`.
#'
#' @param dateColConfig      The list returned by `.getDateColumns()`
#' @param cohortFilterType   "PersonOnly", "PersonDate" or "PersonDateTime"
#' @param cohortDateColumns  The list returned by `.resolveCohortDateColumns()`
#'
#' @return A list with recordStartColumn, recordEndColumn ("" when the table
#'   has no end column for the chosen mode), cohortStartColumn,
#'   cohortEndColumn (the cohort SQL expressions compared with) and
#'   useDatetime
#'
#' @keywords internal
#'
.getCohortFilterColumns <- function(dateColConfig, cohortFilterType, cohortDateColumns) {
  blankIfNa <- function(x) if (length(x) == 0 || is.na(x)) "" else x
  useDatetime <- identical(cohortFilterType, "PersonDateTime") &&
    isTRUE(cohortDateColumns$useDatetime) &&
    !is.na(dateColConfig$datetimeColumn) &&
    # an end date without a matching end datetime cannot be compared in datetime mode
    !(!is.na(dateColConfig$endDateColumn) && is.na(dateColConfig$endDatetimeColumn))
  if (useDatetime) {
    list(
      recordStartColumn = dateColConfig$datetimeColumn,
      recordEndColumn = blankIfNa(dateColConfig$endDatetimeColumn),
      cohortStartColumn = cohortDateColumns$startDatetime,
      cohortEndColumn = cohortDateColumns$endDatetime,
      useDatetime = TRUE
    )
  } else {
    list(
      recordStartColumn = blankIfNa(dateColConfig$dateColumn),
      recordEndColumn = blankIfNa(dateColConfig$endDateColumn),
      cohortStartColumn = cohortDateColumns$startDate,
      cohortEndColumn = cohortDateColumns$endDate,
      useDatetime = FALSE
    )
  }
}

# Column data types ------------------------------------------------------------

#' Classify a database column type
#'
#' @param dbType  The type name reported by the database (e.g. "DATE",
#'                "DATETIME", "TIMESTAMP", "TIMESTAMP WITH TIME ZONE"), or NA
#' @param rClass  Alternatively, the R class of a fetched value ("Date",
#'                "POSIXct"), used when the database type is unknown
#'
#' @return A list with `type` ("date", "datetime" or "unknown") and `dbType`
#'   (the upper-case database type name, or NA)
#'
#' @keywords internal
#'
.classifyColumnType <- function(dbType = NA_character_, rClass = NA_character_) {
  dbType <- if (length(dbType) == 0 || is.na(dbType)) NA_character_ else toupper(trimws(dbType))
  type <- if (!is.na(dbType)) {
    if (dbType == "DATE") "date" else if (grepl("TIME|STAMP", dbType)) "datetime" else "unknown"
  } else if (!is.na(rClass) && rClass %in% c("POSIXct", "POSIXt")) {
    "datetime"
  } else if (!is.na(rClass) && rClass == "Date") {
    "date"
  } else {
    "unknown"
  }
  list(type = type, dbType = dbType)
}

#' SQL listing the column types of tables from INFORMATION_SCHEMA
#'
#' Used where reading one row to learn a column's type would be expensive or
#' would not distinguish the types that matter: on BigQuery a `LIMIT 1` query
#' is billed for a full scan of the columns, and DATETIME and TIMESTAMP both
#' arrive in R as POSIXct although BigQuery cannot compare them. Also used for
#' DuckDB. Not translated by SqlRender (the syntax is platform specific).
#'
#' @param dbms            The dbms
#' @param databaseSchema  The schema (BigQuery: dataset, optionally project-qualified)
#' @param tableNames      Table names
#'
#' @return The SQL, or NULL when the dbms uses the one-row fallback
#'
#' @keywords internal
#'
.columnTypesSql <- function(dbms, databaseSchema, tableNames) {
  tables <- paste0("'", tolower(tableNames), "'", collapse = ", ")
  switch(tolower(dbms),
    bigquery = sprintf(paste(
      "SELECT table_name, column_name, data_type FROM %s.INFORMATION_SCHEMA.COLUMNS",
      "WHERE LOWER(table_name) IN (%s)"), databaseSchema, tables),
    duckdb = sprintf(paste(
      "SELECT table_name, column_name, data_type FROM information_schema.columns",
      "WHERE LOWER(table_schema) = '%s' AND LOWER(table_name) IN (%s)"), tolower(databaseSchema), tables),
    NULL)
}

#' Column types from an INFORMATION_SCHEMA result
#'
#' @param df              A data frame with table_name, column_name and data_type
#'                        (any case)
#' @param columnsByTable  Named list (table) of the column names of interest
#'
#' @return Named list (lower-case table) of named lists (lower-case column) of
#'   `.classifyColumnType()` results, for the columns present
#'
#' @keywords internal
#'
.parseColumnTypes <- function(df, columnsByTable) {
  names(df) <- tolower(names(df))
  result <- list()
  for (tbl in names(columnsByTable)) {
    rows <- df[tolower(df$table_name) == tolower(tbl), , drop = FALSE]
    cols <- intersect(tolower(columnsByTable[[tbl]]), tolower(rows$column_name))
    result[[tolower(tbl)]] <- stats::setNames(lapply(cols, function(cl) {
      .classifyColumnType(dbType = rows$data_type[tolower(rows$column_name) == cl][1])
    }), cols)
  }
  result
}

#' Database type names of the columns of a query, from the driver's result metadata
#'
#' The query is not translated; a `WHERE 1 = 0` query reads no rows.
#'
#' @param connection  A DatabaseConnector connection
#' @param sql         The query
#'
#' @return Named character vector (lower-case column name) of type names, NA
#'   where the driver gives none
#'
#' @keywords internal
#'
.queryColumnTypeNames <- function(connection, sql) {
  res <- DatabaseConnector::dbSendQuery(connection, sql)
  on.exit(DatabaseConnector::dbClearResult(res))
  info <- DatabaseConnector::dbColumnInfo(res)
  types <- if ("field.type" %in% names(info)) as.character(info$field.type) else rep(NA_character_, nrow(info))
  types[!is.na(types) & trimws(types) == ""] <- NA_character_
  stats::setNames(types, tolower(info$name))
}

#' Read the data types of table columns
#'
#' From INFORMATION_SCHEMA where `.columnTypesSql()` supports the dbms
#' (BigQuery, DuckDB); otherwise from the driver's type names for a
#' `WHERE 1 = 0` query (`.queryColumnTypeNames()`), which recognizes
#' time-zone-aware types such as DATETIMEOFFSET, with the R class of one
#' fetched row as a last resort for a column without a type name. An Oracle
#' DATE is classified as a datetime (it keeps the time of day). A table that cannot
#' be inspected is left out, with a warning, so its columns are treated as of
#' unknown type.
#'
#' @param connection      A DatabaseConnector connection
#' @param dbms            The dbms
#' @param databaseSchema  The schema of the tables
#' @param columnsByTable  Named list (table) of the column names of interest
#'
#' @return As `.parseColumnTypes()`
#'
#' @keywords internal
#'
.getColumnTypes <- function(connection, dbms, databaseSchema, columnsByTable) {
  sql <- .columnTypesSql(dbms, databaseSchema, names(columnsByTable))
  if (!is.null(sql)) {
    return(tryCatch(
      .parseColumnTypes(DatabaseConnector::querySql(connection, sql, snakeCaseToCamelCase = FALSE), columnsByTable),
      error = function(e) {
        ParallelLogger::logWarn(sprintf("Could not read column types from INFORMATION_SCHEMA in %s: %s",
                                        databaseSchema, conditionMessage(e)))
        list()
      }))
  }
  result <- list()
  for (tbl in names(columnsByTable)) {
    types <- tryCatch({
      present <- intersect(tolower(columnsByTable[[tbl]]),
                           tolower(DatabaseConnector::dbListFields(conn = connection, name = tbl,
                                                                   databaseSchema = databaseSchema)))
      if (length(present) == 0) {
        list()
      } else {
        dbTypes <- .queryColumnTypeNames(connection, sprintf(
          "SELECT %s FROM %s.%s WHERE 1 = 0", paste(present, collapse = ", "), databaseSchema, tbl))
        colTypes <- stats::setNames(lapply(present, function(cl) {
          t <- .classifyColumnType(dbType = unname(dbTypes[cl]))
          # An Oracle DATE holds a time of day, so it is treated as a datetime (its date part is TRUNC'd)
          if (identical(tolower(dbms), "oracle") && identical(t$dbType, "DATE")) t$type <- "datetime"
          t
        }), present)
        unknown <- present[vapply(colTypes, function(t) t$type == "unknown", TRUE)]
        if (length(unknown) > 0) {
          # Last resort: the R class of a fetched value (DATE arrives as Date, most datetimes as POSIXct)
          sample <- DatabaseConnector::querySql(connection, SqlRender::translate(
            sprintf("SELECT TOP 1 %s FROM %s.%s;", paste(unknown, collapse = ", "), databaseSchema, tbl),
            targetDialect = dbms), snakeCaseToCamelCase = FALSE)
          names(sample) <- tolower(names(sample))
          for (cl in unknown) {
            byClass <- .classifyColumnType(rClass = class(sample[[cl]])[1])
            colTypes[[cl]]$type <- byClass$type
          }
        }
        colTypes
      }
    }, error = function(e) {
      ParallelLogger::logWarn(sprintf("Could not read the column types of %s.%s: %s",
                                      databaseSchema, tbl, conditionMessage(e)))
      NULL
    })
    if (!is.null(types)) result[[tolower(tbl)]] <- types
  }
  result
}

#' Read the types of the CDM date and datetime columns used by the cohort filter
#'
#' @param connection      A DatabaseConnector connection
#' @param dbms            The dbms
#' @param cdmDatabaseSchema The CDM schema
#' @param tableNames      CDM tables of the date-filtered checks (VISIT_OCCURRENCE
#'                        is added, for the denominators)
#' @param cdmVersion      The CDM version
#'
#' @return As `.parseColumnTypes()`
#'
#' @keywords internal
#'
.detectRecordColumnTypes <- function(connection, dbms, cdmDatabaseSchema, tableNames, cdmVersion) {
  tableNames <- unique(tolower(c(tableNames, "visit_occurrence")))
  columnsByTable <- list()
  for (tbl in tableNames) {
    cfg <- .getDateColumns(tbl, cdmVersion)
    cols <- stats::na.omit(c(cfg$dateColumn, cfg$datetimeColumn, cfg$endDateColumn, cfg$endDatetimeColumn))
    if (length(cols) > 0) columnsByTable[[tbl]] <- as.character(cols)
  }
  if (length(columnsByTable) == 0) return(list())
  types <- .getColumnTypes(connection, dbms, cdmDatabaseSchema, columnsByTable)
  for (tbl in names(types)) {
    ParallelLogger::logInfo(sprintf("Column types of %s: %s", tbl, paste(vapply(names(types[[tbl]]), function(cl) {
      t <- types[[tbl]][[cl]]
      sprintf("%s %s", cl, if (is.na(t$dbType)) t$type else t$dbType)
    }, ""), collapse = ", ")))
  }
  types
}

#' Apply the CDM column types to a table's date column configuration
#'
#' Returns the configuration the cohort period filter uses for the table: a
#' datetime column stored as DATE carries no time of day, so it is treated as
#' absent (the table is then compared on its dates), and the types are kept
#' as `columnTypes` for `.buildCohortPeriodFilter()`.
#'
#' @param dateColConfig  The list returned by `.getDateColumns()`
#' @param columnTypes    The table's entry of `.detectRecordColumnTypes()`, or NULL
#'
#' @return `dateColConfig`, adjusted, with `columnTypes`
#'
#' @keywords internal
#'
.applyRecordColumnTypes <- function(dateColConfig, columnTypes) {
  if (is.null(columnTypes)) columnTypes <- list()
  for (field in c("datetimeColumn", "endDatetimeColumn")) {
    cl <- dateColConfig[[field]]
    if (!is.na(cl) && identical(columnTypes[[tolower(cl)]]$type, "date")) {
      dateColConfig[[field]] <- NA_character_
    }
  }
  dateColConfig$columnTypes <- columnTypes
  dateColConfig
}

# SQL expressions -------------------------------------------------------------

#' SQL for the date part of a date or datetime column
#'
#' A DATE column is used as is. Otherwise `CAST(x AS DATE)`, except on Oracle,
#' whose DATE type keeps the time of day (`TRUNC(x)`, passed through
#' unchanged by SqlRender, so only emitted for Oracle), and for a BigQuery
#' TIMESTAMP, an instant whose date depends on the time zone
#' (`CAST(DATETIME(x, '<timeZone>') AS DATE)`; BigQuery's `DATE(x, tz)` is not
#' used because SqlRender rewrites it into invalid SQL).
#' On DuckDB a TIMESTAMPTZ is cast through TIMESTAMP, because a direct cast to
#' DATE needs the ICU extension.
#'
#' @param expr      The column expression, e.g. "c.cohort_start_date"
#' @param dbms      The target dbms
#' @param colType   The column's `.classifyColumnType()` result, or NULL (unknown)
#' @param timeZone  Time zone for BigQuery TIMESTAMP values
#'
#' @return A SQL Server dialect expression (translated by SqlRender)
#'
#' @keywords internal
#'
.sqlDatePart <- function(expr, dbms, colType = NULL, timeZone = "UTC") {
  if (identical(colType$type, "date")) return(expr)
  dbms <- tolower(dbms)
  if (dbms == "oracle") return(sprintf("TRUNC(%s)", expr))
  if (dbms == "bigquery" && identical(colType$dbType, "TIMESTAMP")) {
    return(sprintf("CAST(DATETIME(%s, '%s') AS DATE)", expr, timeZone))
  }
  if (dbms == "duckdb" && isTRUE(grepl("TIME ZONE|TIMESTAMPTZ", colType$dbType))) {
    # Without the ICU extension loaded DuckDB cannot cast TIMESTAMPTZ to DATE directly
    return(sprintf("CAST(CAST(%s AS TIMESTAMP) AS DATE)", expr))
  }
  sprintf("CAST(%s AS DATE)", expr)
}

#' SQL that is true when a datetime value has a time of day other than midnight
#'
#' On BigQuery both sides are DATETIME values (a TIMESTAMP is first converted
#' in `timeZone`), because BigQuery does not compare TIMESTAMP with DATE or
#' DATETIME. Elsewhere the value is compared with its date part, which the
#' database converts implicitly.
#'
#' @inheritParams .sqlDatePart
#'
#' @return A SQL Server dialect boolean expression
#'
#' @keywords internal
#'
.sqlHasTimeOfDay <- function(expr, dbms, colType = NULL, timeZone = "UTC") {
  dbms <- tolower(dbms)
  if (dbms == "bigquery") {
    civil <- if (identical(colType$dbType, "TIMESTAMP")) sprintf("DATETIME(%s, '%s')", expr, timeZone) else expr
    return(sprintf("%s <> CAST(CAST(%s AS DATE) AS DATETIME)", civil, civil))
  }
  sprintf("%s <> %s", expr, .sqlDatePart(expr, dbms, colType, timeZone))
}

#' SQL converting a cohort datetime to the type of the record column it is compared with
#'
#' Only BigQuery needs this: it does not compare TIMESTAMP with DATETIME. The
#' cohort value (one row per cohort period, not the large CDM column) is
#' converted, in `timeZone`: `DATETIME(x, tz)` for a TIMESTAMP compared with
#' a DATETIME, `TIMESTAMP(x, tz)` for a DATETIME compared with a TIMESTAMP.
#'
#' @param expr        The cohort expression
#' @param cohortType  The cohort column's `.classifyColumnType()` result, or NULL
#' @param recordType  The record column's `.classifyColumnType()` result, or NULL
#' @inheritParams .sqlDatePart
#'
#' @return A SQL Server dialect expression
#'
#' @keywords internal
#'
.sqlAlignDatetime <- function(expr, cohortType, recordType, dbms, timeZone = "UTC") {
  if (!identical(tolower(dbms), "bigquery") || is.null(cohortType) || is.null(recordType)) return(expr)
  from <- cohortType$dbType
  to <- recordType$dbType
  if (identical(from, "TIMESTAMP") && identical(to, "DATETIME")) return(sprintf("DATETIME(%s, '%s')", expr, timeZone))
  if (identical(from, "DATETIME") && identical(to, "TIMESTAMP")) return(sprintf("TIMESTAMP(%s, '%s')", expr, timeZone))
  expr
}

# Cohort period filter --------------------------------------------------------

#' Build the cohort period filter and the date-fallback flag for a CDM table
#'
#' Returns the SQL that restricts records of alias `m` to the periods of the
#' cohort rows of alias `c`, and a SQL expression for the 1 / 0
#' `date_fallback_match` flag.
#'
#' Dates are only compared with dates and datetimes with datetimes, using the
#' columns' actual data types: the cohort side is given by `cohortDateColumns`
#' (`.resolveCohortDateColumns()`), and the record side by
#' `dateColConfig$columnTypes` (`.applyRecordColumnTypes()`): a record date
#' column stored as a datetime is compared on its date part, and on BigQuery
#' a cohort datetime is converted to the type (DATETIME or TIMESTAMP) of the
#' record column it is compared with (`.sqlAlignDatetime()`).
#'
#' In date mode (`useDatetime = FALSE`) record dates are compared with the
#' cohort dates, and the flag is always 0.
#'
#' In datetime mode record datetimes are compared with the cohort datetimes.
#' A NULL record datetime is handled by `nullDatetimeRecords`:
#' \itemize{
#'   \item `"matchOnDate"`: the record's *date* is compared with the cohort's
#'     *date* instead, so a record whose time of day is unknown is kept when
#'     it could have overlapped the cohort period. A NULL start datetime falls
#'     back to the start date; a NULL end datetime falls back to the end date,
#'     and when both end values are NULL the record is a single point at its
#'     start. The flag is 1 when any of these date comparisons was used.
#'   \item `"exclude"`: a NULL start datetime excludes the record, and a NULL
#'     end datetime treats the record as a point at its start datetime. The
#'     flag is always 0.
#' }
#'
#' @param dateColConfig        The list returned by `.applyRecordColumnTypes()`
#'                             (or `.getDateColumns()`: types unknown)
#' @param useDatetime          Whether the comparison is in datetime mode
#'                             (`useDatetime` of `.getCohortFilterColumns()`)
#' @param cohortDateColumns    The list returned by `.resolveCohortDateColumns()`
#' @param nullDatetimeRecords  "matchOnDate" or "exclude"
#' @param applyFilter          FALSE when no cohort period filter applies
#'                             (no cohort, or PersonOnly): returns an empty
#'                             filter and a flag of 0
#' @param dbms                 The target dbms
#' @param timeZone             Time zone for BigQuery TIMESTAMP / DATETIME conversions
#'
#' @return A list with `filter` (SQL beginning with AND, or "") and `flag`
#'   (a SQL expression giving 1 or 0)
#'
#' @keywords internal
#'
.buildCohortPeriodFilter <- function(dateColConfig, useDatetime, cohortDateColumns,
                                     nullDatetimeRecords = "matchOnDate", applyFilter = TRUE,
                                     dbms = "sql server", timeZone = "UTC") {
  if (!isTRUE(applyFilter)) {
    return(list(filter = "", flag = "0"))
  }
  types <- dateColConfig$columnTypes
  typeOf <- function(x) if (length(x) == 0 || is.na(x)) NULL else types[[tolower(x)]]
  col <- function(x) if (length(x) == 0 || is.na(x) || x == "") NA_character_ else paste0("m.", x)
  # Record dates: the date part when the column is stored as a datetime
  # (a column of unknown type is taken to be DATE, as the CDM specifies)
  dateCol <- function(x) {
    if (is.na(col(x))) return(NA_character_)
    t <- typeOf(x)
    .sqlDatePart(col(x), dbms, if (is.null(t)) list(type = "date") else t, timeZone)
  }
  sd <- dateCol(dateColConfig$dateColumn)
  ed <- dateCol(dateColConfig$endDateColumn)
  sdt <- col(dateColConfig$datetimeColumn)
  edt <- col(dateColConfig$endDatetimeColumn)
  hasEnd <- !is.na(ed)
  fallback <- identical(nullDatetimeRecords, "matchOnDate")

  # Cohort expressions; on BigQuery cohort datetimes take the record column's type
  csd <- cohortDateColumns$startDate
  ced <- cohortDateColumns$endDate
  align <- function(which, recordColumn) {
    expr <- cohortDateColumns[[paste0(which, "Datetime")]]
    .sqlAlignDatetime(expr, cohortDateColumns[[paste0(which, "DatetimeType")]], typeOf(recordColumn), dbms, timeZone)
  }

  if (!isTRUE(useDatetime)) {
    filter <- if (hasEnd) {
      sprintf("AND %s <= %s\n\tAND COALESCE(%s, %s) >= %s", sd, ced, ed, sd, csd)
    } else {
      sprintf("AND %s >= %s\n\tAND %s <= %s", sd, csd, sd, ced)
    }
    return(list(filter = filter, flag = "0"))
  }

  startVsEnd <- align("end", dateColConfig$datetimeColumn)       # record start datetime vs cohort end
  startVsStart <- align("start", dateColConfig$datetimeColumn)   # record start datetime vs cohort start
  endVsStart <- if (hasEnd) align("start", dateColConfig$endDatetimeColumn) else NA_character_

  if (!fallback) {
    filter <- if (hasEnd) {
      # COALESCE(end, start) needs one type: on BigQuery the two record columns may differ
      endExpr <- if (identical(typeOf(dateColConfig$endDatetimeColumn)$dbType, typeOf(dateColConfig$datetimeColumn)$dbType)) {
        sprintf("COALESCE(%s, %s) >= %s", edt, sdt, endVsStart)
      } else {
        sprintf("(%s >= %s OR (%s IS NULL AND %s >= %s))", edt, endVsStart, edt, sdt, startVsStart)
      }
      sprintf("AND %s <= %s\n\tAND %s", sdt, startVsEnd, endExpr)
    } else {
      sprintf("AND %s >= %s\n\tAND %s <= %s", sdt, startVsStart, sdt, startVsEnd)
    }
    return(list(filter = filter, flag = "0"))
  }

  # matchOnDate: compare the datetime when present, otherwise the date with the cohort date
  startOnOrBeforeCohortEnd <- sprintf(
    "(%s <= %s OR (%s IS NULL AND %s <= %s))", sdt, startVsEnd, sdt, sd, ced)
  startOnOrAfterCohortStart <- sprintf(
    "(%s >= %s OR (%s IS NULL AND %s >= %s))", sdt, startVsStart, sdt, sd, csd)
  if (hasEnd) {
    endOnOrAfterCohortStart <- sprintf(paste0(
      "(%s >= %s",
      "\n\t\tOR (%s IS NULL AND %s >= %s)",
      "\n\t\tOR (%s IS NULL AND %s IS NULL AND %s))"),
      edt, endVsStart, edt, ed, csd, edt, ed, startOnOrAfterCohortStart)
    filter <- sprintf("AND %s\n\tAND %s", startOnOrBeforeCohortEnd, endOnOrAfterCohortStart)
    flag <- sprintf("CASE WHEN %s IS NULL OR (%s IS NULL AND %s IS NOT NULL) THEN 1 ELSE 0 END", sdt, edt, ed)
  } else {
    filter <- sprintf("AND %s\n\tAND %s", startOnOrAfterCohortStart, startOnOrBeforeCohortEnd)
    flag <- sprintf("CASE WHEN %s IS NULL THEN 1 ELSE 0 END", sdt)
  }
  list(filter = filter, flag = flag)
}

# Cohort date columns ---------------------------------------------------------

#' Decide which cohort columns the cohort period filter compares with
#'
#' The cohort table's columns are used according to their actual data type
#' and content, not their names: `cohort_start_date` / `cohort_end_date` may
#' be stored as DATE or as DATETIME / TIMESTAMP, and
#' `cohort_start_datetime` / `cohort_end_datetime` may be absent, partly
#' populated, DATE typed, or hold dates at midnight.
#'
#' Cohort dates (for date comparisons): `cohort_start_date` /
#' `cohort_end_date` as stored when they are DATE typed; otherwise their date
#' part (`.sqlDatePart()`), so a date is never compared with a value that
#' has a time of day.
#'
#' Cohort datetimes (PersonDateTime only), the first pair that is datetime
#' typed, populated for every cohort row, and has a time of day other than
#' midnight in at least one row:
#' \enumerate{
#'   \item `cohort_start_datetime` / `cohort_end_datetime`
#'   \item `cohort_start_date` / `cohort_end_date` (a datetime stored in the
#'     date columns)
#' }
#' Without such a pair the comparison is in date mode and a warning gives the
#' reason. A pair whose values are all at midnight is taken to hold dates.
#'
#' @param columnInfo        NULL when the table cannot be inspected (sqlOnly),
#'                          otherwise a list with `nRows` and `columns`: a
#'                          named list (by lower-case column name) of
#'                          `.classifyColumnType()` results with `nNonNull` and
#'                          `nWithTime` added, for the cohort date columns
#'                          present in the table, and `error` when the table
#'                          could not be inspected
#' @param cohortFilterType  "PersonOnly", "PersonDate" or "PersonDateTime"
#' @param dbms              The target dbms
#' @param timeZone          Time zone for BigQuery TIMESTAMP values
#'
#' @return A list with `useDatetime`; the SQL expressions (alias `c`)
#'   `startDate`, `endDate`, `startDatetime`, `endDatetime` (NA without
#'   datetime mode); `startDatetimeType`, `endDatetimeType` (the chosen
#'   columns' `.classifyColumnType()` results, NULL when unknown); and
#'   `description` (for the log)
#'
#' @keywords internal
#'
.resolveCohortDateColumns <- function(columnInfo, cohortFilterType, dbms, timeZone = "UTC") {
  wantDatetime <- identical(cohortFilterType, "PersonDateTime")
  colOf <- function(name) if (is.null(columnInfo)) NULL else columnInfo$columns[[name]]

  # Cohort dates: as stored only when known to be DATE typed
  dateExpr <- function(name) .sqlDatePart(paste0("c.", name), dbms, colOf(name), timeZone)
  result <- list(useDatetime = FALSE,
                 startDate = dateExpr("cohort_start_date"), endDate = dateExpr("cohort_end_date"),
                 startDatetime = NA_character_, endDatetime = NA_character_,
                 startDatetimeType = NULL, endDatetimeType = NULL, description = "")

  if (is.null(columnInfo)) {
    # sqlOnly: the table cannot be inspected; take the requested mode at face value
    if (wantDatetime) {
      result$useDatetime <- TRUE
      result$startDatetime <- "c.cohort_start_datetime"
      result$endDatetime <- "c.cohort_end_datetime"
    }
    result$description <- paste(
      "cohort table not inspected (sqlOnly): cohort dates are compared on the date part of cohort_start_date /",
      "cohort_end_date", if (wantDatetime) "and cohort datetimes are cohort_start_datetime / cohort_end_datetime" else "")
    return(result)
  }

  if (!is.null(columnInfo$error)) {
    result$description <- sprintf(
      "the cohort date columns could not be inspected (%s), so their date part is compared and no cohort datetimes are used",
      gsub("\\s+", " ", columnInfo$error))
    return(result)
  }

  describe <- function(name) {
    info <- colOf(name)
    if (is.null(info)) return(sprintf("%s: absent", name))
    sprintf("%s: %s, %.0f of %.0f rows populated, %.0f with a time of day",
            name, if (is.na(info$dbType)) info$type else info$dbType, info$nNonNull, columnInfo$nRows, info$nWithTime)
  }
  allNames <- c("cohort_start_date", "cohort_end_date", "cohort_start_datetime", "cohort_end_datetime")
  result$description <- paste(vapply(allNames, describe, ""), collapse = "; ")
  if (!wantDatetime) {
    return(result)
  }

  # Why a start/end pair cannot supply cohort datetimes, or NULL when it can
  pairProblem <- function(startName, endName) {
    s <- colOf(startName)
    e <- colOf(endName)
    if (is.null(s) || is.null(e)) return("absent")
    if (!identical(s$type, "datetime") || !identical(e$type, "datetime")) return("not datetime typed")
    if (columnInfo$nRows == 0) return("the cohort has no rows")
    if (s$nNonNull < columnInfo$nRows || e$nNonNull < columnInfo$nRows) return("not populated for every cohort row")
    if (s$nWithTime + e$nWithTime == 0) return("every value is at midnight (dates stored as datetimes)")
    NULL
  }
  candidates <- list(c("cohort_start_datetime", "cohort_end_datetime"), c("cohort_start_date", "cohort_end_date"))
  reasons <- character(0)
  for (pair in candidates) {
    problem <- pairProblem(pair[1], pair[2])
    if (is.null(problem)) {
      result$useDatetime <- TRUE
      result$startDatetime <- paste0("c.", pair[1])
      result$endDatetime <- paste0("c.", pair[2])
      result$startDatetimeType <- colOf(pair[1])[c("type", "dbType")]
      result$endDatetimeType <- colOf(pair[2])[c("type", "dbType")]
      return(result)
    }
    reasons <- c(reasons, sprintf("%s / %s: %s", pair[1], pair[2], problem))
  }
  result$description <- paste0(result$description, ". No cohort datetimes: ", paste(reasons, collapse = "; "))
  result
}

#' SQL counting, per cohort date column, the populated rows and the rows with a time of day
#'
#' @param dbms                  The dbms
#' @param cohortDatabaseSchema  Schema of the cohort table
#' @param cohortTableName       Name of the cohort table
#' @param cohortDefinitionId    The cohort definition id
#' @param columnTypes           Named list (column) of `.classifyColumnType()`
#'                              results for the cohort date columns present
#' @param timeZone              Time zone for BigQuery TIMESTAMP values
#'
#' @return SQL Server dialect SQL (translated by SqlRender) giving n_rows,
#'   nn_<column> and nt_<column>
#'
#' @keywords internal
#'
.cohortDateCountsSql <- function(dbms, cohortDatabaseSchema, cohortTableName, cohortDefinitionId,
                                 columnTypes, timeZone = "UTC") {
  parts <- c("COUNT_BIG(*) AS n_rows", unlist(lapply(names(columnTypes), function(n) {
    c(sprintf("COUNT_BIG(%s) AS nn_%s", n, n),
      if (identical(columnTypes[[n]]$type, "date")) sprintf("0 AS nt_%s", n)
      else sprintf("SUM(CASE WHEN %s THEN 1 ELSE 0 END) AS nt_%s", .sqlHasTimeOfDay(n, dbms, columnTypes[[n]], timeZone), n))
  })))
  sprintf("SELECT %s FROM %s.%s WHERE cohort_definition_id IN (%s);", paste(parts, collapse = ", "),
          cohortDatabaseSchema, cohortTableName, paste(cohortDefinitionId, collapse = ", "))
}

#' Combine cohort column types and counts into the input of `.resolveCohortDateColumns()`
#'
#' @param columnTypes  As for `.cohortDateCountsSql()`
#' @param counts       The one-row result of `.cohortDateCountsSql()` (any case)
#'
#' @return The `columnInfo` list of `.resolveCohortDateColumns()`
#'
#' @keywords internal
#'
.parseCohortDateCounts <- function(columnTypes, counts) {
  names(counts) <- tolower(names(counts))
  num <- function(x) { x <- suppressWarnings(as.numeric(x[1])); if (length(x) == 0 || is.na(x)) 0 else x }
  list(nRows = num(counts$n_rows),
       columns = stats::setNames(lapply(names(columnTypes), function(n) c(columnTypes[[n]], list(
         nNonNull = num(counts[[paste0("nn_", n)]]),
         nWithTime = num(counts[[paste0("nt_", n)]])))), names(columnTypes)))
}

#' Inspect the cohort table's date columns
#'
#' Reads the data type of `cohort_start_date`, `cohort_end_date`,
#' `cohort_start_datetime` and `cohort_end_datetime` (those present) with
#' `.getColumnTypes()`, counts per column the populated rows and the rows
#' with a time of day other than midnight (`.cohortDateCountsSql()`), and
#' passes the result to `.resolveCohortDateColumns()`. Logs the columns
#' chosen, with a warning when PersonDateTime has to compare dates.
#'
#' @param connection            A DatabaseConnector connection
#' @param dbms                  The dbms of the connection
#' @param cohortDatabaseSchema  Schema of the cohort table
#' @param cohortTableName       Name of the cohort table
#' @param cohortDefinitionId    The cohort definition id
#' @param cohortFilterType      "PersonDate" or "PersonDateTime"
#' @param timeZone              Time zone for BigQuery TIMESTAMP values
#'
#' @return The list returned by `.resolveCohortDateColumns()`
#'
#' @keywords internal
#'
.detectCohortDateColumns <- function(connection, dbms, cohortDatabaseSchema, cohortTableName,
                                     cohortDefinitionId, cohortFilterType, timeZone = "UTC") {
  allNames <- c("cohort_start_date", "cohort_end_date", "cohort_start_datetime", "cohort_end_datetime")
  columnInfo <- tryCatch({
    types <- .getColumnTypes(connection, dbms, cohortDatabaseSchema,
                             stats::setNames(list(allNames), cohortTableName))[[tolower(cohortTableName)]]
    if (length(types) == 0) {
      list(nRows = 0, columns = list(), error = "none of these columns were found in the cohort table")
    } else {
      types <- types[intersect(allNames, names(types))]
      sql <- .cohortDateCountsSql(dbms, cohortDatabaseSchema, cohortTableName, cohortDefinitionId, types, timeZone)
      .parseCohortDateCounts(types, DatabaseConnector::querySql(
        connection, SqlRender::translate(sql, targetDialect = dbms), snakeCaseToCamelCase = FALSE))
    }
  }, error = function(e) {
    list(nRows = 0, columns = list(), error = conditionMessage(e))
  })

  resolved <- .resolveCohortDateColumns(columnInfo, cohortFilterType, dbms, timeZone)
  if (resolved$useDatetime) {
    ParallelLogger::logInfo(sprintf(
      "Cohort period filter: datetimes %s / %s, dates %s / %s (%s)",
      resolved$startDatetime, resolved$endDatetime, resolved$startDate, resolved$endDate, resolved$description))
  } else if (identical(cohortFilterType, "PersonDateTime")) {
    ParallelLogger::logWarn(sprintf(paste(
      "cohortFilterType = 'PersonDateTime' but the cohort table has no usable datetimes; records are compared",
      "on their dates with %s / %s (%s)"), resolved$startDate, resolved$endDate, resolved$description))
  } else {
    ParallelLogger::logInfo(sprintf("Cohort period filter: dates %s / %s (%s)",
                                    resolved$startDate, resolved$endDate, resolved$description))
  }
  resolved
}

#' Warn about the TIMESTAMP / DATETIME conversions the cohort period filter makes on BigQuery
#'
#' @param dbms               The dbms
#' @param cohortDateColumns  The list returned by `.resolveCohortDateColumns()`
#' @param recordColumnTypes  The list returned by `.detectRecordColumnTypes()`
#' @param timeZone           The conversion time zone
#'
#' @return The conversions, as text (invisibly)
#'
#' @keywords internal
#'
.logDatetimeConversions <- function(dbms, cohortDateColumns, recordColumnTypes, timeZone) {
  notes <- character(0)
  if (!identical(tolower(dbms), "bigquery")) return(invisible(notes))
  cohortTypes <- unique(stats::na.omit(c(cohortDateColumns$startDatetimeType$dbType,
                                         cohortDateColumns$endDatetimeType$dbType)))
  if (grepl("DATETIME\\(", paste(cohortDateColumns$startDate, cohortDateColumns$endDate))) {
    notes <- c(notes, sprintf("the cohort date columns are TIMESTAMP: their dates are taken in time zone '%s'", timeZone))
  }
  if (isTRUE(cohortDateColumns$useDatetime)) {
    for (tbl in names(recordColumnTypes)) {
      recTypes <- unique(stats::na.omit(vapply(recordColumnTypes[[tbl]], function(t) if (t$type == "datetime") t$dbType else NA_character_, "")))
      differ <- setdiff(recTypes, cohortTypes)
      if (length(differ) > 0 && length(cohortTypes) > 0) {
        notes <- c(notes, sprintf("%s datetimes are %s and the cohort datetimes %s: the cohort values are converted in time zone '%s'",
                                  tbl, paste(differ, collapse = "/"), paste(cohortTypes, collapse = "/"), timeZone))
      }
    }
  }
  for (n in notes) ParallelLogger::logWarn(sprintf("BigQuery TIMESTAMP / DATETIME conversion: %s", n))
  invisible(notes)
}
