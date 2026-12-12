namespace JobMaster.Sdk.Utils;

public static class DisposableExtensions
{
    /// <summary>Disposes, ignoring any exception.</summary>
    public static void SafeDispose(this IDisposable disposable)
    {
        try
        {
            disposable.Dispose();
        }
        catch
        {
            // Swallow
        }
    }
}