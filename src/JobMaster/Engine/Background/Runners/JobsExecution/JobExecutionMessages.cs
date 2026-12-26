using JobMaster.Sdk.Utils;
using JobMaster.Engine.Utils;

namespace JobMaster.Engine.Background.Runners.JobsExecution;

/// <summary>
/// Text of an attempt. A failed one has the same shape on every failure path: what happened, then what happens next,
/// then (only when the log has more, i.e. a stack trace) where to look. Used for the execution's <c>OutcomeMessage</c>
/// (shown on the attempt in the dashboard) and its JobExecutionRecord log line. Ids are base64, like everything users read.
/// Never the job's message data or metadata.
/// </summary>
internal static class JobExecutionMessages
{
    // Keeps the attempt summary short; the full exception is in the log.
    private const int MaxExceptionMessageLength = 500;
    private const string SeeLogs = "See the job's logs for the full error.";

    /// <summary>e.g. <c>Succeeded after 120 ms.</c> (the handler's own time, like a failure's).</summary>
    public static string Succeeded(long elapsedMs)
    {
        return $"Succeeded after {elapsedMs} ms.";
    }

    /// <summary>e.g. <c>Failed after 120 ms: InvalidOperationException: Gateway down. Retrying in 00:02:00 (RetryDelays). See the job's logs for the full error.</c></summary>
    public static string HandlerFailed(long elapsedMs, Exception exception, string nextStep)
    {
        return $"Failed after {elapsedMs} ms: {DescribeException(exception)}. {nextStep} {SeeLogs}";
    }

    /// <summary>e.g. <c>Timed out after 61250 ms (timeout 00:01:00). Retrying in 00:00:30 (RetryDelays).</c></summary>
    public static string TimedOut(long elapsedMs, TimeSpan timeout, string nextStep)
    {
        return $"Timed out after {elapsedMs} ms (timeout {timeout:c}). {nextStep}";
    }

    /// <summary>
    /// The previous run of the same recurring schedule still holds its overlap lock; failed, not retried. e.g.
    /// <c>Not run: overlap with a run still in progress of recurring schedule dASiATOR6XWKcUi-bsYYKA (TimeSpanInterval 00:00:20). Failed, not retried.</c>
    /// The expression is left out when the schedule couldn't be read.
    /// </summary>
    public static string RecurringOverlap(Guid recurringScheduleId, string? expressionTypeId, string? expression)
    {
        var expressionText = string.IsNullOrEmpty(expression) ? string.Empty : $" ({expressionTypeId} {expression})";
        return $"Not run: overlap with a run still in progress of recurring schedule {recurringScheduleId.ToBase64()}{expressionText}. Failed, not retried.";
    }

    /// <summary>The job's recurring schedule no longer exists; failed, not retried.</summary>
    public static string RecurringScheduleNotFound(Guid recurringScheduleId)
    {
        return $"Not run: recurring schedule {recurringScheduleId.ToBase64()} was not found. Failed, not retried.";
    }

    /// <summary>
    /// Ended by an abort request; not retried. e.g. <c>Aborted after 120 ms: an abort was requested.</c>, or without the
    /// time when the handler hadn't started.
    /// </summary>
    public static string Aborted(long? elapsedMs)
    {
        return elapsedMs.HasValue
            ? $"Aborted after {elapsedMs} ms: an abort was requested."
            : "Not run: an abort was requested.";
    }

    /// <summary>The job changed on master during the run (another process is probably running it).</summary>
    public static string ConcurrentChange(JobStatus currentStatus)
    {
        return $"Recorded as failed: the job changed on master during the run (now {currentStatus}); it's probably running in another process. {SeeLogs}";
    }

    private static string DescribeException(Exception exception)
    {
        var message = exception.Message.Replace("\r", " ").Replace("\n", " ").Trim();
        if (message.Length > MaxExceptionMessageLength)
        {
            message = message.Substring(0, MaxExceptionMessageLength) + "…";
        }

        return string.IsNullOrEmpty(message) ? exception.GetType().Name : $"{exception.GetType().Name}: {message.TrimEnd('.')}";
    }
}
