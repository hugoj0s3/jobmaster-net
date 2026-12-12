namespace JobMaster.Sdk.Models;

/// <summary>What happened to each item of a bulk insert.</summary>
public enum BulkInsertStatus
{
    /// <summary>This call inserted the item.</summary>
    Inserted = 1,
    /// <summary>The item already existed, so it wasn't inserted again.</summary>
    AlreadyInserted = 2,
    /// <summary>The insert didn't report the item and a follow-up query didn't find it, so it can't be confirmed as saved.</summary>
    Unknown = 3,
}
