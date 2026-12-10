namespace JobMaster.Engine.Abstractions.Background;

internal enum TicketResultStatus
{
    Success,
    Failed,
    Locked,
    Skipped
}