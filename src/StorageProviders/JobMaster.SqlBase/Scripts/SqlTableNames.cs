namespace JobMaster.SqlBase.Scripts;

/// <summary>Table names, before the table prefix. Renaming one points the provider at a different table.</summary>
internal static class SqlTableNames
{
    public const string Job = "job";
    public const string RecurringSchedule = "recurring_schedule";
    public const string GenericRecordEntry = "generic_record_entry";
}
