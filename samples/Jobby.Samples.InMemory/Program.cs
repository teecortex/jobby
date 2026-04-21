using Jobby.Core.Interfaces;
using Jobby.Core.Interfaces.ServerModules.PermanentLockedGroupsCheck;
using Jobby.Core.Models;
using Jobby.Core.Services;
using Jobby.InMemory.ConfigurationExtensions;
using Microsoft.Extensions.Logging;

namespace Jobby.Samples.InMemory;

internal static class Program
{
    public static async Task Main()
    {
        var loggerFactory = LoggerFactory.Create(x => x.AddConsole());

        var builder = new JobbyBuilder();
        builder.AddJob<HelloJobCommand, HelloJobCommandHandler>();

        builder
            .UseInMemory()
            .UsePermanentLocksStorage(static _ => new NoopPermanentLocksStorage())
            .UseLoggerFactory(loggerFactory)
            .UseExecutionScopeFactory(new SimpleJobExecutionScopeFactory())
            .UseServerSettings(new JobbyServerSettings
            {
                PollingIntervalMs = 200,
                TakeToProcessingBatchSize = 10,
                MaxDegreeOfParallelism = 4,
                DeleteCompleted = true,
                Queues =
                [
                    new QueueSettings { QueueName = QueueSettings.DefaultQueueName }
                ]
            });

        var client = builder.CreateJobbyClient();
        var server = builder.CreateJobbyServer();

        Console.WriteLine("Enqueue 5 jobs and run server for ~2s.");
        for (var i = 1; i <= 5; i++)
        {
            client.EnqueueCommand(new HelloJobCommand { Number = i });
        }

        server.StartBackgroundService();
        await Task.Delay(2000);
        server.SendStopSignal();

        Console.WriteLine("Done. Press Enter to exit.");
        Console.ReadLine();
    }

    private sealed class NoopPermanentLocksStorage : IPermanentLocksStorage
    {
        public Task FreezePermanentLockedJobsFromTopOfQueue(string queueName, int batchSize, List<JobWithGroupModel> frozenIds)
        {
            frozenIds.Clear();
            return Task.CompletedTask;
        }

        public Task<GroupUnlockingStatusModel?> UnfreezeBatchAndUnlockIfAllUnfrozen()
        {
            return Task.FromResult<GroupUnlockingStatusModel?>(null);
        }
    }
}

public sealed class HelloJobCommand : IJobCommand
{
    public int Number { get; init; }
    public static string GetJobName() => "HelloJob";
}

public sealed class HelloJobCommandHandler : IJobCommandHandler<HelloJobCommand>
{
    public Task ExecuteAsync(HelloJobCommand command, JobExecutionContext ctx)
    {
        Console.WriteLine($"Hello from job #{command.Number} at {DateTime.UtcNow:O}");
        return Task.CompletedTask;
    }
}

internal sealed class SimpleJobExecutionScopeFactory : IJobExecutionScopeFactory
{
    public IJobExecutionScope CreateJobExecutionScope() => new SimpleJobExecutionScope();
}

internal sealed class SimpleJobExecutionScope : IJobExecutionScope
{
    public void Dispose()
    {
    }

    public object? GetService(Type type)
    {
        if (type == typeof(IJobCommandHandler<HelloJobCommand>))
        {
            return new HelloJobCommandHandler();
        }

        return null;
    }
}

