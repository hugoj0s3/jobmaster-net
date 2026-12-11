using System.Runtime.CompilerServices;
using JobMaster.Sdk.Models;

namespace JobMaster.Sdk;

/// <summary>Writes to JobMaster's log, the same one the engine writes to (shown in the dashboard).</summary>
public interface IJobMasterLogWriter
{
    /// <summary>
    /// Writes one entry. Prefer the <see cref="JobMasterLogWriterExtensions"/> helpers (<c>Debug</c>, <c>Warn</c>,
    /// <c>Error</c>, ...), which fill in the source member, file and line.
    /// </summary>
    /// <param name="referenceId">What the entry is about, e.g. a job id or the cluster id.</param>
    void Log(
        JobMasterLogLevel level,
        string message,
        JobMasterLogCategory? category = null,
        string? referenceId = null,
        Exception? exception = null,
        string? sourceMember = null,
        string? sourceFile = null,
        int? sourceLine = null);
}

public static class JobMasterLogWriterExtensions
{
    public static void Debug(
        this IJobMasterLogWriter logger,
        string message,
        JobMasterLogCategory? category = null,
        string? referenceId = null,
        Exception? exception = null,
        [CallerMemberName] string? sourceMember = null,
        [CallerFilePath] string? sourceFile = null,
        [CallerLineNumber] int sourceLine = 0)
    {
        logger.Log(JobMasterLogLevel.Debug, message, category, referenceId, exception, sourceMember, sourceFile, sourceLine);
    }

    public static void Debug(
        this IJobMasterLogWriter logger,
        string message,
        JobMasterLogCategory category,
        Guid referenceId,
        Exception? exception = null,
        [CallerMemberName] string? sourceMember = null,
        [CallerFilePath] string? sourceFile = null,
        [CallerLineNumber] int sourceLine = 0)
    {
        logger.Debug(message, category, referenceId.ToString("N"), exception, sourceMember, sourceFile, sourceLine);
    }

    public static void Info(
        this IJobMasterLogWriter logger,
        string message,
        JobMasterLogCategory? category = null,
        string? referenceId = null,
        Exception? exception = null,
        [CallerMemberName] string? sourceMember = null,
        [CallerFilePath] string? sourceFile = null,
        [CallerLineNumber] int sourceLine = 0)
    {
        logger.Log(JobMasterLogLevel.Info, message, category, referenceId, exception, sourceMember, sourceFile, sourceLine);
    }

    public static void Info(
        this IJobMasterLogWriter logger,
        string message,
        JobMasterLogCategory category,
        Guid referenceId,
        Exception? exception = null,
        [CallerMemberName] string? sourceMember = null,
        [CallerFilePath] string? sourceFile = null,
        [CallerLineNumber] int sourceLine = 0)
    {
        logger.Info(message, category, referenceId.ToString("N"), exception, sourceMember, sourceFile, sourceLine);
    }

    public static void Warn(
        this IJobMasterLogWriter logger,
        string message,
        JobMasterLogCategory? category = null,
        string? referenceId = null,
        Exception? exception = null,
        [CallerMemberName] string? sourceMember = null,
        [CallerFilePath] string? sourceFile = null,
        [CallerLineNumber] int sourceLine = 0)
    {
        logger.Log(JobMasterLogLevel.Warning, message, category, referenceId, exception, sourceMember, sourceFile, sourceLine);
    }

    public static void Warn(
        this IJobMasterLogWriter logger,
        string message,
        JobMasterLogCategory category,
        Guid referenceId,
        Exception? exception = null,
        [CallerMemberName] string? sourceMember = null,
        [CallerFilePath] string? sourceFile = null,
        [CallerLineNumber] int sourceLine = 0)
    {
        logger.Warn(message, category, referenceId.ToString("N"), exception, sourceMember, sourceFile, sourceLine);
    }

    public static void Error(
        this IJobMasterLogWriter logger,
        string message,
        JobMasterLogCategory? category = null,
        string? referenceId = null,
        Exception? exception = null,
        [CallerMemberName] string? sourceMember = null,
        [CallerFilePath] string? sourceFile = null,
        [CallerLineNumber] int sourceLine = 0)
    {
        logger.Log(JobMasterLogLevel.Error, message, category, referenceId, exception, sourceMember, sourceFile, sourceLine);
    }

    public static void Error(
        this IJobMasterLogWriter logger,
        string message,
        JobMasterLogCategory category,
        Guid referenceId,
        Exception? exception = null,
        [CallerMemberName] string? sourceMember = null,
        [CallerFilePath] string? sourceFile = null,
        [CallerLineNumber] int sourceLine = 0)
    {
        logger.Error(message, category, referenceId.ToString("N"), exception, sourceMember, sourceFile, sourceLine);
    }

    public static void Critical(
        this IJobMasterLogWriter logger,
        string message,
        JobMasterLogCategory? category = null,
        string? referenceId = null,
        Exception? exception = null,
        [CallerMemberName] string? sourceMember = null,
        [CallerFilePath] string? sourceFile = null,
        [CallerLineNumber] int sourceLine = 0)
    {
        logger.Log(JobMasterLogLevel.Critical, message, category, referenceId, exception, sourceMember, sourceFile, sourceLine);
    }

    public static void Critical(
        this IJobMasterLogWriter logger,
        string message,
        JobMasterLogCategory category,
        Guid referenceId,
        Exception? exception = null,
        [CallerMemberName] string? sourceMember = null,
        [CallerFilePath] string? sourceFile = null,
        [CallerLineNumber] int sourceLine = 0)
    {
        logger.Critical(message, category, referenceId.ToString("N"), exception, sourceMember, sourceFile, sourceLine);
    }
}
