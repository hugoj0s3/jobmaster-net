namespace JobMaster.Engine.Abstractions.Background;

/// <summary>
/// Tells whether the running code is part of one piece of work: the work calls <see cref="Enter"/> when it starts,
/// and from then on <see cref="IsInside"/> is true in that work's async flow (everything it awaits or starts, on
/// any thread) and false everywhere else. Like <see cref="ThreadStaticAttribute"/>, but it follows <c>await</c>.
/// </summary>
internal sealed class AsyncFlowGuard
{
    private readonly AsyncLocal<bool> inside = new();

    /// <summary>Marks the current async flow, and what it awaits or starts from now on, as inside the work.</summary>
    public void Enter() => inside.Value = true;

    public bool IsInside => inside.Value;
}
