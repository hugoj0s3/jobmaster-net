using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Services;

/// <summary>
/// Requests to the process that owns a job or a worker (abort, stop), stored on master. The owner reads them, does
/// what they ask and acks them, which deletes them: a stored signal means "not done yet".
/// </summary>
/// <remarks>
/// Signals are read from memory, refreshed in the background through the change sentinel: a new or acked signal is
/// seen by every process, the sending one included, within the type's
/// <see cref="JobMasterConstants.SignalsAllowDiscrepancy"/> plus a load. Whoever acts on one checks it against the
/// resource, since the copy can be that old.
/// </remarks>
public interface IMasterSignalService : IJobMasterClusterAwareService
{
    /// <summary>
    /// Saves a signal for <paramref name="resourceId"/>, unless one of the same type and resource is still pending. It
    /// lives <see cref="JobMasterConstants.SignalsTimeToLive"/>, whatever the type.
    /// </summary>
    /// <param name="type">What is asked, and of what kind of resource.</param>
    /// <param name="resourceId">The job's or worker's ID, depending on <paramref name="type"/>.</param>
    /// <param name="data">What the request needs besides the resource, such as a grace period.</param>
    /// <returns>
    /// <c>true</c> when saved (an expired one with the same type and resource is replaced); <c>false</c> when one is
    /// still pending: it's kept, and this one isn't saved.
    /// </returns>
    /// <exception cref="ArgumentException">The resource ID is empty.</exception>
    Task<bool> SendAsync(SignalType type, string resourceId, IDictionary<string, string>? data = null);

    /// <inheritdoc cref="SendAsync"/>
    bool Send(SignalType type, string resourceId, IDictionary<string, string>? data = null);

    /// <summary>Deletes the signals of these resources. Missing ones are fine.</summary>
    Task AckAsync(SignalType type, IList<string> resourceIds);

    /// <summary>
    /// Deletes a signal nobody acked, such as one left behind by a job that ended before it was seen. Unlike
    /// <see cref="AckAsync"/>, it logs a warning with <paramref name="reason"/>, only when a signal was in fact there to
    /// delete. A missing one is fine.
    /// </summary>
    /// <param name="type">The signal's type.</param>
    /// <param name="resourceId">The job's or worker's ID, depending on <paramref name="type"/>.</param>
    /// <param name="reason">Why it's deleted without an ack, for the log.</param>
    Task DeleteAsync(SignalType type, string resourceId, string reason);

    /// <inheritdoc cref="DeleteAsync"/>
    void Delete(SignalType type, string resourceId, string reason);

    /// <summary>
    /// The signals of this type that haven't expired, from memory: those of <paramref name="resourceIds"/>, or all of
    /// them when none are given. Returns copies.
    /// </summary>
    Task<IList<SignalRecord>> GetAsync(SignalType type, params string[] resourceIds);
}
