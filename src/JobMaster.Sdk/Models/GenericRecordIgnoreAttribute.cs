namespace JobMaster.Sdk.Models;

/// <summary>
/// The property isn't saved in a <see cref="GenericRecordEntry"/> nor read back from one: for values filled in on
/// every read, such as a last heartbeat.
/// </summary>
[AttributeUsage(AttributeTargets.Property)]
public sealed class GenericRecordIgnoreAttribute : Attribute
{
}
