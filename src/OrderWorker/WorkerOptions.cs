namespace OrderWorker;

public class WorkerOptions
{
    public const string SectionName = "Worker";

    public int ProcessingDelayMs { get; set; } = 2500;
    public double SimulatedFailureRate { get; set; } = 0.0;
}
