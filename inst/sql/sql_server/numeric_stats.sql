/*********
VALUE_AS_NUMBER_CHECK

Parameters used in this template:
cdmDatabaseSchema = @cdmDatabaseSchema
cdmTableName = @cdmTableName
cdmFieldName = @cdmFieldName
conceptId = @conceptId
unitConceptId = @unitConceptId
dateColumn = @dateColumn, datetimeColumn = @datetimeColumn
cohortFilterType = @cohortFilterType (PersonOnly, PersonDate, PersonDateTime)
recordStartColumn = @recordStartColumn, recordEndColumn = @recordEndColumn (optional)
cohortStartColumn = @cohortStartColumn, cohortEndColumn = @cohortEndColumn
nullDatetimeRecords = @nullDatetimeRecords (matchOnDate, exclude)
XXXSAVE_FULL_RESULTXXX
XXXQUERYNAME___@conceptNameXXX
{@cohort}?{
cohortDefinitionId = @cohortDefinitionId
cohortDatabaseSchema = @cohortDatabaseSchema
cohortTableName = @cohortTableName
}
additionalSQLFilters = @additionalSQLFilters (optional, additional WHERE clause conditions; hasAdditionalSQLFilters = @hasAdditionalSQLFilters)
**********/

SELECT
	m.person_id,
	m.visit_occurrence_id,
	m.@dateColumn as measurement_date,
	-- As stored: NULL when the record has no datetime (tables without a datetime column repeat the date)
	m.@datetimeColumn as measurement_datetime,
	-- 1 when the record had no datetime and was matched to the cohort period on its date
	-- (PersonDateTime with nullDatetimeRecords = 'matchOnDate'), otherwise 0
	@dateFallbackFlag as date_fallback_match,
	m.@cdmFieldName as measurement_concept_id,
	m.value_as_concept_id,
	m.value_as_number,
	m.unit_concept_id

FROM @cdmDatabaseSchema.@cdmTableName m
	{@cohort}?{
		JOIN @cohortDatabaseSchema.@cohortTableName c
			ON m.person_id = c.subject_id
			AND c.cohort_definition_id = @cohortDefinitionId
	}
WHERE
	m.@cdmFieldName IN (@conceptId)
	{'@unitConceptId' != '' & '@unitConceptId' != 'NA' & '@unitConceptId' != '-1'}?{
		AND m.unit_concept_id IN (@unitConceptId)
	}
	-- Cohort period filter, built in R (.buildCohortPeriodFilter): empty without a cohort or with PersonOnly.
	-- record dates vs cohort dates, or record datetimes vs cohort datetimes in PersonDateTime mode, where a
	-- NULL record datetime is compared on its date with the cohort date when nullDatetimeRecords = 'matchOnDate'
	@cohortPeriodFilter
	{@hasAdditionalSQLFilters}?{
		AND (m.@additionalSQLFilters)
	};
