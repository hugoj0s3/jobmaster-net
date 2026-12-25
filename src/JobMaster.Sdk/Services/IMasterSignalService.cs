using JobMaster.Sdk.Models;

namespace JobMaster.Sdk.Services;

/// <summary>
/// Requests to the process that owns a job or a worker (abort, stop), stored on master. The owner reads them, does
/// what they ask and acks them, which deletes them: a stored signal means "not done yet".
/// </summary>
/// <remarks>
/// Signals are read from memory, refreshed in the background through the change sentinel: a new or acked signal is
/// seen by every process, the sending one included, within <see cref="JobMasterConstants.SignalsAllowDiscrepancy"/>
/// plus a load. Whoever acts on one checks it against the resource, since the copy can be that old.
/// </remarks>
public interface IMasterSignalService : IJobMasterClusterAwareService
{
    /// <summary>
    /// Saves the signal, replacing the one with the same type and resource. Sets <see cref="SignalRecord.SentAt"/> and
    /// <see cref="SignalRecord.ClusterId"/>.
    /// </summary>
    /// <exception cref="ArgumentException">The resource ID is empty, or <see cref="SignalRecord.ExpiresAt"/> has passed.</exception>
    Task SendAsync(SignalRecord signal);

    /// <summary>Deletes the signals of these resources. Missing ones are fine.</summary>
    Task AckAsync(SignalType type, IList<string> resourceIds);

    /// <summary>
    /// The signals of this type that haven't expired, from memory: those of <paramref name="resourceIds"/>, or all of
    /// them when none are given. Returns copies.
    /// </summary>
    Task<IList<SignalRecord>> GetAsync(SignalType type, params string[] resourceIds);
}
