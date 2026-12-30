/*********
PATIENT_AND_ENCOUNTER_CHECK

Parameters used in this template:
cdmDatabaseSchema = @cdmDatabaseSchema
cdmTableName = @cdmTableName
cdmFieldName = @cdmFieldName
conceptId = @conceptId
cohortFilterType = @cohortFilterType (PersonOnly, PersonDate, PersonDateTime)
useDatetime = @useDatetime (TRUE when the check compares datetimes; see .getCohortFilterColumns)
nullDatetimeRecords = @nullDatetimeRecords (matchOnDate, exclude)
{@cohort}?{
cohortDefinitionId = @cohortDefinitionId
cohortDatabaseSchema = @cohortDatabaseSchema
cohortTableName = @cohortTableName
}
XXXSAVE_FULL_RESULTXXX
XXXQUERYNAME___@PatEncStatsXXX
**********/

SELECT
	COUNT(DISTINCT m.person_id) as persons,
	COUNT(DISTINCT m.visit_occurrence_id) as encounters

FROM @cdmDatabaseSchema.VISIT_OCCURRENCE m
	{@cohort}?{
		JOIN @cohortDatabaseSchema.@cohortTableName c
			ON m.person_id = c.subject_id
			AND c.cohort_definition_id = @cohortDefinitionId
	}
{@cohort & @cohortFilterType != 'PersonOnly'}?{
WHERE 1=1
	-- Same comparison mode as the check's own records (runCheck.R, .buildCohortPeriodFilter on
	-- VISIT_OCCURRENCE): visit dates vs cohort dates, or visit datetimes vs cohort datetimes in datetime
	-- mode, where a visit with a NULL datetime is compared on its date with the cohort date when
	-- nullDatetimeRecords = 'matchOnDate'. A visit with no end is a single point at its start.
	@visitCohortPeriodFilter
}
