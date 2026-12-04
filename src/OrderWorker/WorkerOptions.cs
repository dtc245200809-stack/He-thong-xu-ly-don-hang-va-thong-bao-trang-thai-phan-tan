namespace OrderWorker;

public class WorkerOptions
{
    public const string SectionName = "Worker";

    public int ProcessingDelayMs { get; set; } = 2500;
    public double SimulatedFailureRate { get; set; } = 0.0;
    public string? WorkerId { get; set; }

    public string ResolveWorkerId() =>
        string.IsNullOrWhiteSpace(WorkerId)
            ? $"worker-{Environment.MachineName}-{Environment.ProcessId}"
            : WorkerId.Trim();
}
