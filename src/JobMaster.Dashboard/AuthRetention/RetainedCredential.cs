namespace JobMaster.Dashboard;

/// <summary>The credentials of a signed-in user, as kept by <see cref="IJobMasterAuthRetentionStorage"/>.</summary>
public sealed class RetainedCredential
{
    /// <summary>The credential values. They aren't encrypted.</summary>
    public IReadOnlyDictionary<string, string> Secrets { get; set; } = new Dictionary<string, string>();

    /// <summary>When the credentials stop being valid, in UTC.</summary>
    public DateTime ExpiresAt { get; set; }
}
