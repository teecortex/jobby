using Jobby.Core.Interfaces;
using Jobby.Core.Models;
using Jobby.Core.Services;
using Jobby.InMemory;
using Jobby.TestsUtils.Jobs;

namespace Jobby.Tests.InMemory;

public class InMemoryJobbyStorageTests
{
    [Fact]
    public async Task TakeBatchToProcessingAsync_ReturnsReadyToRun_UpdatesStatusAndStartedCount_AndSetsServerId()
    {
        var factory = CreateJobsFactory();
        var storage = new InMemoryJobbyStorage();

        var first = factory.CreateRecurrent(new TestJobCommand(), "*/20 * * * *", new RecurrentJobOpts
        {
            QueueName = QueueSettings.DefaultQueueName,
            StartTime = DateTime.UtcNow.AddMinutes(-10),
            IsExclusive = false,
        });
        var second = factory.Create(new TestJobCommand(), new JobOpts
        {
            QueueName = QueueSettings.DefaultQueueName,
            StartTime = DateTime.UtcNow.AddMinutes(-5),
        });

        // should not be returned because the other queue name
        var otherQueue = factory.Create(new TestJobCommand(), new JobOpts
        {
            QueueName = "other",
            StartTime = DateTime.UtcNow.AddMinutes(-100),
        });

        // should not be returned because of status
        var waitingPrev = factory.CreateSequenceBuilder()
            .Add(new TestJobCommand(), new JobOpts { StartTime = DateTime.UtcNow.AddMinutes(-100) })
            .Add(new TestJobCommand(), new JobOpts { StartTime = DateTime.UtcNow.AddMinutes(-99) })
            .GetJobs()[1];

        // should not be returned because of time
        var inFuture = factory.Create(new TestJobCommand(), new JobOpts
        {
            QueueName = QueueSettings.DefaultQueueName,
            StartTime = DateTime.UtcNow.AddMinutes(100),
        });

        await storage.BulkInsertJobsAsync([first, second, otherQueue, waitingPrev, inFuture]);

        var result = new List<JobExecutionModel>();
        var request = new GetJobsRequest
        {
            QueueName = QueueSettings.DefaultQueueName,
            BatchSize = 2,
            ServerId = "serverId",
        };

        await storage.TakeBatchToProcessingAsync(request, result);

        Assert.Equal(2, result.Count);
        Assert.All(result, j => Assert.Equal(request.ServerId, j.ServerId));

        // Jobs are returned sorted by ScheduledStartAt
        Assert.Equal(first.Id, result[0].Id);
        Assert.Equal(1, result[0].StartedCount);
        Assert.Equal(second.Id, result[1].Id);
        Assert.Equal(1, result[1].StartedCount);

        // Taken jobs should not be taken again without reschedule
        result.Clear();
        await storage.TakeBatchToProcessingAsync(request, result);
        Assert.Empty(result);
    }

    [Fact]
    public async Task TakeBatchToProcessingAsync_WhenDisableSerializableGroupsFalse_TakesAtMostOneFromEachGroup()
    {
        var factory = CreateJobsFactory();
        var storage = new InMemoryJobbyStorage();

        var withoutGroup = factory.Create(new TestJobCommand(), new JobOpts
        {
            QueueName = QueueSettings.DefaultQueueName,
            StartTime = DateTime.UtcNow.AddMinutes(-5),
        });

        var firstFromGroup = factory.Create(new TestJobCommand(), new JobOpts
        {
            QueueName = QueueSettings.DefaultQueueName,
            StartTime = DateTime.UtcNow.AddMinutes(-4),
            SerializableGroupId = "gid",
        });
        var secondFromGroup = factory.Create(new TestJobCommand(), new JobOpts
        {
            QueueName = QueueSettings.DefaultQueueName,
            StartTime = DateTime.UtcNow.AddMinutes(-3),
            SerializableGroupId = "gid",
        });

        await storage.BulkInsertJobsAsync([withoutGroup, firstFromGroup, secondFromGroup]);

        var result = new List<JobExecutionModel>();
        await storage.TakeBatchToProcessingAsync(new GetJobsRequest
        {
            QueueName = QueueSettings.DefaultQueueName,
            BatchSize = 10,
            ServerId = "serverId",
            DisableSerializableGroups = false,
        }, result);

        Assert.Equal(2, result.Count);
        Assert.Equal(withoutGroup.Id, result[0].Id);
        Assert.Equal(firstFromGroup.Id, result[1].Id);
    }

    [Fact]
    public async Task TakeBatchToProcessingAsync_WhenDisableSerializableGroupsTrue_TakesMultipleFromSameGroup()
    {
        var factory = CreateJobsFactory();
        var storage = new InMemoryJobbyStorage();

        var firstFromGroup = factory.Create(new TestJobCommand(), new JobOpts
        {
            QueueName = QueueSettings.DefaultQueueName,
            StartTime = DateTime.UtcNow.AddMinutes(-4),
            SerializableGroupId = "gid",
        });
        var secondFromGroup = factory.Create(new TestJobCommand(), new JobOpts
        {
            QueueName = QueueSettings.DefaultQueueName,
            StartTime = DateTime.UtcNow.AddMinutes(-3),
            SerializableGroupId = "gid",
        });

        await storage.BulkInsertJobsAsync([firstFromGroup, secondFromGroup]);

        var result = new List<JobExecutionModel>();
        await storage.TakeBatchToProcessingAsync(new GetJobsRequest
        {
            QueueName = QueueSettings.DefaultQueueName,
            BatchSize = 10,
            ServerId = "serverId",
            DisableSerializableGroups = true,
        }, result);

        Assert.Equal(2, result.Count);
        Assert.Equal(firstFromGroup.Id, result[0].Id);
        Assert.Equal(secondFromGroup.Id, result[1].Id);
    }

    [Fact]
    public async Task TakeBatchToProcessingAsync_DoesNotReturnJobFromLockedGroup_WhenGroupLockerRescheduledAfterStartAndLockGroupIfFailedTrue()
    {
        var factory = CreateJobsFactory();
        var storage = new InMemoryJobbyStorage();

        var locker = factory.Create(new TestJobCommand(), new JobOpts
        {
            QueueName = QueueSettings.DefaultQueueName,
            StartTime = DateTime.UtcNow.AddMinutes(-10),
            SerializableGroupId = "gid",
            LockGroupIfFailed = true
        });
        var locked = factory.Create(new TestJobCommand(), new JobOpts
        {
            QueueName = QueueSettings.DefaultQueueName,
            StartTime = DateTime.UtcNow.AddMinutes(-9),
            SerializableGroupId = "gid",
        });

        await storage.BulkInsertJobsAsync([locker, locked]);

        var taken = new List<JobExecutionModel>();
        var request = new GetJobsRequest
        {
            QueueName = QueueSettings.DefaultQueueName,
            BatchSize = 10,
            ServerId = "serverId",
        };

        // take locker to processing (StartedCount=1)
        await storage.TakeBatchToProcessingAsync(request, taken);
        Assert.Single(taken);
        Assert.Equal(locker.Id, taken[0].Id);

        // reschedule locker for the future -> status Scheduled with StartedCount>0 => locks group
        await storage.RescheduleProcessingJobAsync(taken[0], DateTime.UtcNow.AddMinutes(10));

        taken.Clear();
        await storage.TakeBatchToProcessingAsync(request, taken);
        Assert.Empty(taken);
    }

    [Fact]
    public async Task UpdateProcessingJobToCompletedAsync_UnlocksNextJobInSequence()
    {
        var factory = CreateJobsFactory();
        var storage = new InMemoryJobbyStorage();

        var jobs = factory.CreateSequenceBuilder()
            .Add(new TestJobCommand(), new JobOpts { QueueName = QueueSettings.DefaultQueueName, StartTime = DateTime.UtcNow.AddMinutes(-2) })
            .Add(new TestJobCommand(), new JobOpts { QueueName = QueueSettings.DefaultQueueName, StartTime = DateTime.UtcNow.AddMinutes(-1) })
            .GetJobs();

        await storage.BulkInsertJobsAsync(jobs);

        var result = new List<JobExecutionModel>();
        var request = new GetJobsRequest
        {
            QueueName = QueueSettings.DefaultQueueName,
            BatchSize = 10,
            ServerId = "serverId",
        };

        await storage.TakeBatchToProcessingAsync(request, result);
        Assert.Single(result);
        var first = result[0];
        Assert.Equal(jobs[0].Id, first.Id);

        await storage.UpdateProcessingJobToCompletedAsync(first);

        result.Clear();
        await storage.TakeBatchToProcessingAsync(request, result);
        Assert.Single(result);
        Assert.Equal(jobs[1].Id, result[0].Id);
    }

    [Fact]
    public async Task BulkUpdateProcessingJobsToCompletedAsync_UnlocksNextJobs()
    {
        var factory = CreateJobsFactory();
        var storage = new InMemoryJobbyStorage();

        var jobs = factory.CreateSequenceBuilder()
            .Add(new TestJobCommand(), new JobOpts { QueueName = QueueSettings.DefaultQueueName, StartTime = DateTime.UtcNow.AddMinutes(-2) })
            .Add(new TestJobCommand(), new JobOpts { QueueName = QueueSettings.DefaultQueueName, StartTime = DateTime.UtcNow.AddMinutes(-1) })
            .GetJobs();

        await storage.BulkInsertJobsAsync(jobs);

        var taken = new List<JobExecutionModel>();
        var request = new GetJobsRequest
        {
            QueueName = QueueSettings.DefaultQueueName,
            BatchSize = 10,
            ServerId = "serverId",
        };
        await storage.TakeBatchToProcessingAsync(request, taken);
        Assert.Single(taken);

        await storage.BulkUpdateProcessingJobsToCompletedAsync(new CompleteJobsBatch
        {
            ServerId = request.ServerId,
            JobIds = [taken[0].Id],
            NextJobIds = [jobs[1].Id],
        });

        taken.Clear();
        await storage.TakeBatchToProcessingAsync(request, taken);
        Assert.Single(taken);
        Assert.Equal(jobs[1].Id, taken[0].Id);
    }

    [Fact]
    public async Task InsertJobAsync_WhenExclusiveJobWithSameNameAlreadyExists_ReplacesOldJob()
    {
        var factory = CreateJobsFactory();
        var storage = new InMemoryJobbyStorage();

        var first = factory.CreateRecurrent(new TestJobCommand(), "*/10 * * * *", new RecurrentJobOpts
        {
            QueueName = QueueSettings.DefaultQueueName,
            StartTime = DateTime.UtcNow.AddMinutes(-5),
            IsExclusive = true,
        });
        var second = factory.CreateRecurrent(new TestJobCommand(), "*/10 * * * *", new RecurrentJobOpts
        {
            QueueName = QueueSettings.DefaultQueueName,
            StartTime = DateTime.UtcNow.AddMinutes(-4),
            IsExclusive = true,
        });

        await storage.InsertJobAsync(first);
        await storage.InsertJobAsync(second);

        var result = new List<JobExecutionModel>();
        await storage.TakeBatchToProcessingAsync(new GetJobsRequest
        {
            QueueName = QueueSettings.DefaultQueueName,
            BatchSize = 10,
            ServerId = "serverId",
            DisableSerializableGroups = true,
        }, result);

        Assert.Single(result);
        Assert.Equal(second.Id, result[0].Id);
    }

    private static IJobsFactory CreateJobsFactory()
    {
        return new JobbyBuilder().CreateJobsFactory();
    }
}

