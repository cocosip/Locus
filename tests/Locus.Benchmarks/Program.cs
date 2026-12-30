using BenchmarkDotNet.Running;

namespace Locus.Benchmarks
{
    public class Program
    {
        public static int Main(string[] args)
        {
            if (OrphanRebuildPeakMemoryCommand.ShouldRun(args))
                return OrphanRebuildPeakMemoryCommand.RunAsync(args).GetAwaiter().GetResult();

            if (MetadataColdStartMemoryCommand.ShouldRun(args))
                return MetadataColdStartMemoryCommand.RunAsync(args).GetAwaiter().GetResult();

            if (AsyncJournalDrainCommand.ShouldRun(args))
                return AsyncJournalDrainCommand.RunAsync(args).GetAwaiter().GetResult();

            if (MetadataPersistenceContentionCommand.ShouldRun(args))
                return MetadataPersistenceContentionCommand.RunAsync(args).GetAwaiter().GetResult();

            if (ProjectionCrashCheckCommand.ShouldRun(args))
                return ProjectionCrashCheckCommand.RunAsync(args).GetAwaiter().GetResult();

            if (args.Length > 0 && args[0] == "quota-scale")
                return QuotaScaleCommand.RunAsync(args).GetAwaiter().GetResult();

            if (PhysicalScaleCommand.ShouldRun(args))
                return PhysicalScaleCommand.RunAsync(args).GetAwaiter().GetResult();

            BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
            return 0;
        }
    }
}
