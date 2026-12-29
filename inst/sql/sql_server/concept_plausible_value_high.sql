
/*********
CONCEPT LEVEL check:
PLAUSIBLE_VALUE_HIGH - find any MEASUREMENT records that have VALUE_AS_NUMBER with non-null value > plausible high value

Parameters used in this template:
cdmDatabaseSchema = @cdmDatabaseSchema
cdmTableName = @cdmTableName
cdmFieldName = @cdmFieldName
conceptId = @conceptId
unitConceptId = @unitConceptId
plausibleValueHigh = @plausibleValueHigh
cohortFilterType = @cohortFilterType (PersonOnly, PersonDate, PersonDateTime)
recordStartColumn = @recordStartColumn, recordEndColumn = @recordEndColumn (optional)
cohortStartColumn = @cohortStartColumn, cohortEndColumn = @cohortEndColumn
nullDatetimeRecords = @nullDatetimeRecords (matchOnDate, exclude)
{@cohort}?{
cohortDefinitionId = @cohortDefinitionId
cohortDatabaseSchema = @cohortDatabaseSchema
cohortTableName = @cohortTableName
}
additionalSQLFilters = @additionalSQLFilters (optional, additional WHERE clause conditions; hasAdditionalSQLFilters = @hasAdditionalSQLFilters)
**********/


SELECT 
	num_violated_rows, 
	CASE 
		WHEN denominator.num_rows = 0 THEN 0 
		ELSE 1.0*num_violated_rows/denominator.num_rows 
	END AS pct_violated_rows,
	denominator.num_rows AS num_denominator_rows
FROM
(
	SELECT 
		COUNT_BIG(*) AS num_violated_rows
	FROM
	(
		/*violatedRowsBegin*/
		SELECT 
			m.* 
		FROM @cdmDatabaseSchema.@cdmTableName m
		{@cohort}?{
			JOIN @cohortDatabaseSchema.@cohortTableName c
				ON m.person_id = c.subject_id
				AND c.cohort_definition_id = @cohortDefinitionId
		}
		WHERE m.@cdmFieldName IN (@conceptId)
			{'@unitConceptId' != '' & '@unitConceptId' != 'NA' & '@unitConceptId' != '-1'}?{
				AND m.unit_concept_id IN (@unitConceptId)
			}:{
				AND (m.unit_concept_id IS NULL OR m.unit_concept_id = 0)
			}
			AND m.value_as_number IS NOT NULL
			AND m.value_as_number > @plausibleValueHigh
			-- Cohort period filter, built in R (.buildCohortPeriodFilter): empty without a cohort or with PersonOnly.
			-- record dates vs cohort dates, or record datetimes vs cohort datetimes in PersonDateTime mode, where a
			-- NULL record datetime is compared on its date with the cohort date when nullDatetimeRecords = 'matchOnDate'
			@cohortPeriodFilter
			{@hasAdditionalSQLFilters}?{
				AND (m.@additionalSQLFilters)
			}
		/*violatedRowsEnd*/
	) violated_rows
) violated_row_count,
( 
	SELECT 
		COUNT_BIG(*) AS num_rows
	FROM @cdmDatabaseSchema.@cdmTableName m
	{@cohort}?{
		JOIN @cohortDatabaseSchema.@cohortTableName c
			ON m.person_id = c.subject_id
			AND c.cohort_definition_id = @cohortDefinitionId
	}
	WHERE m.@cdmFieldName IN (@conceptId)
		{'@unitConceptId' != '' & '@unitConceptId' != 'NA' & '@unitConceptId' != '-1'}?{
			AND m.unit_concept_id IN (@unitConceptId)
		}:{
			AND (m.unit_concept_id IS NULL OR m.unit_concept_id = 0)
		}
		AND value_as_number IS NOT NULL
		-- Cohort period filter, built in R (.buildCohortPeriodFilter): empty without a cohort or with PersonOnly.
		-- record dates vs cohort dates, or record datetimes vs cohort datetimes in PersonDateTime mode, where a
		-- NULL record datetime is compared on its date with the cohort date when nullDatetimeRecords = 'matchOnDate'
		@cohortPeriodFilter
		{@hasAdditionalSQLFilters}?{
			AND (m.@additionalSQLFilters)
		}
) denominator
;
