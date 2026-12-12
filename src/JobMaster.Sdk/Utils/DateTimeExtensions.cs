namespace JobMaster.Sdk.Utils;

public static class DateTimeExtensions
{
    public static DateTime AsUtc(this DateTime dt) => DateTime.SpecifyKind(dt, DateTimeKind.Utc);

    public static DateTime? AsUtc(this DateTime? dt) => dt.HasValue ? DateTime.SpecifyKind(dt.Value, DateTimeKind.Utc) : (DateTime?)null;
}
