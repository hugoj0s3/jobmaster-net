namespace JobMaster;

/// <summary>
/// Defines the operational mode of a JobMaster cluster.
/// </summary>
public enum ClusterMode
{
    /// <summary>Normal operation — the cluster schedules and dispatches jobs.</summary>
    Active = 1,

    /// <summary>
    /// The cluster is moving its work to another cluster (<c>MigrateTo(targetActiveClusterId)</c>).
    /// It starts no new jobs: its waiting jobs and recurring schedules are moved to the target, and run there.
    /// Jobs already handed to its workers finish here.
    /// <para>
    /// Use it to switch clusters without downtime: point your app at the new cluster, set the old one to
    /// Migrating, and no job is lost.
    /// </para>
    /// </summary>
    Migrating = 2,

    /// <summary>
    /// The cluster is kept for its history only. It accepts no new jobs or recurring schedules:
    /// scheduling or rescheduling on it throws an <see cref="System.InvalidOperationException"/>.
    /// <para>
    /// With a target (<c>SetAsArchived(targetActiveClusterId)</c>), its unfinished jobs and active recurring
    /// schedules are moved to the target and run there, including any that arrive later.
    /// </para>
    /// <para>
    /// For that, run one worker of the archived cluster in an app that also configures the target.
    /// Until one runs, the jobs wait on the archived cluster.
    /// </para>
    /// <para>Without a target, your app fails at startup if the cluster still has unfinished jobs or recurring schedules.</para>
    /// </summary>
    Archived = 3,
}
