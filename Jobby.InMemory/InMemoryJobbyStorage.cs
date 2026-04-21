using System.Collections.Concurrent;
using System.Collections.Generic;
using Jobby.Core.Interfaces;
using Jobby.Core.Models;

namespace Jobby.InMemory;

public class InMemoryJobbyStorage : IJobbyStorage
{
    private readonly object _sync = new();

    private readonly ConcurrentDictionary<Guid, JobInMemoryModel> _jobs = new();
    private readonly ConcurrentDictionary<string, SortedSet<(DateTime ScheduledStart, Guid Id)>> _scheduledByQueue = new();
    private readonly ConcurrentDictionary<string, Guid> _exclusiveByJobName = new();

    public Task<Guid> InsertJobAsync(JobCreationModel job)
    {
        return Task.FromResult(InsertJob(job));
    }

    public Guid InsertJob(JobCreationModel job)
    {
        lock (_sync)
        {
            return InsertJobUnlocked(job);
        }
    }

    public Task BulkInsertJobsAsync(IReadOnlyList<JobCreationModel> jobs)
    {
        BulkInsertJobs(jobs);
        return Task.CompletedTask;
    }

    public void BulkInsertJobs(IReadOnlyList<JobCreationModel> jobs)
    {
        lock (_sync)
        {
            foreach (var job in jobs)
            {
                InsertJobUnlocked(job);
            }
        }
    }

    public Task TakeBatchToProcessingAsync(GetJobsRequest request, List<JobExecutionModel> result)
    {
        result.Clear();
        var now = DateTime.UtcNow;

        lock (_sync)
        {
            var sorted = GetOrCreateScheduledSet(request.QueueName);
            var toTake = SelectJobsToTake(sorted, request.QueueName, request.BatchSize, now, request.DisableSerializableGroups);

            foreach (var id in toTake)
            {
                if (!_jobs.TryGetValue(id, out var state))
                {
                    continue;
                }

                RemoveFromScheduledIndexUnlocked(state.Job);

                state.Job.Status = JobStatus.Processing;
                state.StartedCount++;

                result.Add(ToExecutionModel(state, request.ServerId));
            }

            result.Sort(static (a, b) => a.ScheduledStartAt.CompareTo(b.ScheduledStartAt));
        }

        return Task.CompletedTask;
    }

    public Task UpdateProcessingJobToFailedAsync(JobExecutionModel job, string error)
    {
        lock (_sync)
        {
            if (!_jobs.TryGetValue(job.Id, out var state))
            {
                return Task.CompletedTask;
            }

            if (state.Job.Status != JobStatus.Processing)
            {
                return Task.CompletedTask;
            }

            state.Job.Status = JobStatus.Failed;
        }

        return Task.CompletedTask;
    }

    public Task RescheduleProcessingJobAsync(JobExecutionModel job, DateTime scheduledStartTime, string? error = null)
    {
        lock (_sync)
        {
            if (!_jobs.TryGetValue(job.Id, out var state))
            {
                return Task.CompletedTask;
            }

            if (state.Job.Status != JobStatus.Processing)
            {
                return Task.CompletedTask;
            }

            state.Job.Status = JobStatus.Scheduled;
            state.Job.ScheduledStartAt = scheduledStartTime;
            AddToScheduledIndexUnlocked(state.Job);
        }

        return Task.CompletedTask;
    }

    public Task UpdateProcessingJobToCompletedAsync(JobExecutionModel job)
    {
        lock (_sync)
        {
            if (!_jobs.TryGetValue(job.Id, out var state))
            {
                return Task.CompletedTask;
            }

            if (state.Job.Status != JobStatus.Processing)
            {
                return Task.CompletedTask;
            }

            state.Job.Status = JobStatus.Completed;
            if (job.NextJobId.HasValue)
            {
                UnlockNextJobIfWaitingPrevUnlocked(job.NextJobId.Value);
            }
        }

        return Task.CompletedTask;
    }

    public Task BulkUpdateProcessingJobsToCompletedAsync(CompleteJobsBatch jobs)
    {
        lock (_sync)
        {
            foreach (var jobId in jobs.JobIds)
            {
                if (!_jobs.TryGetValue(jobId, out var state))
                {
                    continue;
                }

                if (state.Job.Status != JobStatus.Processing)
                {
                    continue;
                }

                state.Job.Status = JobStatus.Completed;
            }

            foreach (var nextId in jobs.NextJobIds)
            {
                UnlockNextJobIfWaitingPrevUnlocked(nextId);
            }
        }

        return Task.CompletedTask;
    }

    public Task DeleteProcessingJobAsync(JobExecutionModel job)
    {
        lock (_sync)
        {
            if (!_jobs.TryGetValue(job.Id, out var state))
            {
                return Task.CompletedTask;
            }

            if (state.Job.Status != JobStatus.Processing)
            {
                return Task.CompletedTask;
            }

            var nextId = job.NextJobId;
            RemoveJobStateUnlocked(job.Id);

            if (nextId.HasValue)
            {
                UnlockNextJobIfWaitingPrevUnlocked(nextId.Value);
            }
        }

        return Task.CompletedTask;
    }

    public Task BulkDeleteProcessingJobsAsync(CompleteJobsBatch jobs)
    {
        lock (_sync)
        {
            foreach (var jobId in jobs.JobIds)
            {
                if (!_jobs.TryGetValue(jobId, out var state))
                {
                    continue;
                }

                if (state.Job.Status != JobStatus.Processing)
                {
                    continue;
                }

                RemoveJobStateUnlocked(jobId);
            }

            foreach (var nextId in jobs.NextJobIds)
            {
                UnlockNextJobIfWaitingPrevUnlocked(nextId);
            }
        }

        return Task.CompletedTask;
    }

    public Task BulkDeleteNotStartedJobsAsync(IReadOnlyList<Guid> jobIds)
    {
        BulkDeleteNotStartedJobs(jobIds);
        return Task.CompletedTask;
    }

    public void BulkDeleteNotStartedJobs(IReadOnlyList<Guid> jobIds)
    {
        lock (_sync)
        {
            foreach (var id in jobIds)
            {
                if (!_jobs.TryGetValue(id, out var state))
                {
                    continue;
                }

                if (state.Job.Status != JobStatus.Scheduled && state.Job.Status != JobStatus.WaitingPrev)
                {
                    continue;
                }

                RemoveJobStateUnlocked(id);
            }
        }
    }

    public Task BulkDeleteRecurrentAsync(IReadOnlyList<Guid> jobIds)
    {
        BulkDeleteRecurrent(jobIds);
        return Task.CompletedTask;
    }

    public void BulkDeleteRecurrent(IReadOnlyList<Guid> jobIds)
    {
        lock (_sync)
        {
            foreach (var id in jobIds)
            {
                if (!_jobs.TryGetValue(id, out var state))
                {
                    continue;
                }

                if (state.Job.Schedule == null)
                {
                    continue;
                }

                RemoveJobStateUnlocked(id);
            }
        }
    }

    public Task DeleteExclusiveByNameAsync(string jobName)
    {
        DeleteExclusiveByName(jobName);
        return Task.CompletedTask;
    }

    public void DeleteExclusiveByName(string jobName)
    {
        lock (_sync)
        {
            var toRemove = new List<Guid>();
            foreach (var kv in _jobs)
            {
                var j = kv.Value.Job;
                if (j.IsExclusive && j.JobName == jobName)
                {
                    toRemove.Add(kv.Key);
                }
            }

            foreach (var id in toRemove)
            {
                RemoveJobStateUnlocked(id);
            }
        }
    }

    public Task SendHeartbeatAsync(string serverId) => Task.CompletedTask;

    public Task DeleteLostServersAndRestartTheirJobsAsync(DateTime minLastHeartbeat,
        List<string> deletedServerIds, List<StuckJobModel> stuckJobs)
    {
        deletedServerIds.Clear();
        stuckJobs.Clear();
        return Task.CompletedTask;
    }

    private Guid InsertJobUnlocked(JobCreationModel job)
    {
        if (job.IsExclusive && _exclusiveByJobName.TryGetValue(job.JobName, out var oldId))
        {
            RemoveJobStateUnlocked(oldId);
        }

        var state = new JobInMemoryModel { Job = job, StartedCount = 0 };
        _jobs[job.Id] = state;

        if (job.IsExclusive)
        {
            _exclusiveByJobName[job.JobName] = job.Id;
        }

        AddToScheduledIndexUnlocked(job);

        return job.Id;
    }

    private SortedSet<(DateTime ScheduledStart, Guid Id)> GetOrCreateScheduledSet(string queueName)
    {
        return _scheduledByQueue.GetOrAdd(queueName,
            static _ => new SortedSet<(DateTime, Guid)>());
    }

    private void AddToScheduledIndexUnlocked(JobCreationModel job)
    {
        if (job.Status != JobStatus.Scheduled)
        {
            return;
        }

        var set = GetOrCreateScheduledSet(job.QueueName);
        set.Add((job.ScheduledStartAt, job.Id));
    }

    private void RemoveFromScheduledIndexUnlocked(JobCreationModel job)
    {
        if (job.Status != JobStatus.Scheduled)
        {
            return;
        }

        if (_scheduledByQueue.TryGetValue(job.QueueName, out var list))
        {
            list.Remove((job.ScheduledStartAt, job.Id));
        }
    }

    private List<Guid> SelectJobsToTake(
        SortedSet<(DateTime ScheduledStart, Guid Id)> sorted,
        string queueName,
        int batchSize,
        DateTime now,
        bool disableSerializableGroups)
    {
        var toTake = new List<Guid>(Math.Min(batchSize, sorted.Count));

        if (disableSerializableGroups)
        {
            foreach (var key in sorted)
            {
                var id = key.Id;
                if (!_jobs.TryGetValue(id, out var state))
                {
                    continue;
                }

                if (state.Job.QueueName != queueName || state.Job.Status != JobStatus.Scheduled || state.Job.ScheduledStartAt > now)
                {
                    continue;
                }

                toTake.Add(id);
                if (toTake.Count >= batchSize)
                {
                    break;
                }
            }

            return toTake;
        }

        var seenGroups = new HashSet<string>();
        foreach (var key in sorted)
        {
            var id = key.Id;
            if (!_jobs.TryGetValue(id, out var state))
            {
                continue;
            }

            var j = state.Job;
            if (j.QueueName != queueName || j.Status != JobStatus.Scheduled || j.ScheduledStartAt > now)
            {
                continue;
            }

            if (!HasNoSerializableGroupLockConflict(state))
            {
                continue;
            }

            if (j.SerializableGroupId != null)
            {
                if (!seenGroups.Add(j.SerializableGroupId))
                {
                    continue;
                }
            }

            toTake.Add(id);
            if (toTake.Count >= batchSize)
            {
                break;
            }
        }

        return toTake;
    }

    private bool HasNoSerializableGroupLockConflict(JobInMemoryModel candidate)
    {
        var gid = candidate.Job.SerializableGroupId;
        if (gid == null)
        {
            return true;
        }

        foreach (var kv in _jobs)
        {
            if (kv.Key == candidate.Job.Id)
            {
                continue;
            }

            if (kv.Value.Job.SerializableGroupId != gid)
            {
                continue;
            }

            if (IsGroupLocker(kv.Value))
            {
                return false;
            }
        }

        return true;
    }

    private static bool IsGroupLocker(JobInMemoryModel s)
    {
        if (s.Job.SerializableGroupId == null)
        {
            return false;
        }

        if (s.Job.Status == JobStatus.Processing)
        {
            return true;
        }

        if (s.Job.LockGroupIfFailed && s.Job.Status == JobStatus.Failed)
        {
            return true;
        }

        if (s.Job.LockGroupIfFailed && s.Job.Status == JobStatus.Scheduled && s.StartedCount > 0)
        {
            return true;
        }

        return false;
    }

    private void UnlockNextJobIfWaitingPrevUnlocked(Guid nextJobId)
    {
        if (!_jobs.TryGetValue(nextJobId, out var nextState))
        {
            return;
        }

        if (nextState.Job.Status != JobStatus.WaitingPrev)
        {
            return;
        }

        nextState.Job.Status = JobStatus.Scheduled;
        AddToScheduledIndexUnlocked(nextState.Job);
    }

    private void RemoveJobStateUnlocked(Guid id)
    {
        if (!_jobs.TryRemove(id, out var state))
        {
            return;
        }

        var job = state.Job;
        if (job.IsExclusive && _exclusiveByJobName.TryGetValue(job.JobName, out var mappedId) && mappedId == id)
        {
            _exclusiveByJobName.TryRemove(job.JobName, out _);
        }

        RemoveFromScheduledIndexUnlocked(job);
    }

    private JobExecutionModel ToExecutionModel(JobInMemoryModel state, string serverId)
    {
        var j = state.Job;
        return new JobExecutionModel
        {
            Id = j.Id,
            JobName = j.JobName,
            JobParam = j.JobParam,
            Schedule = j.Schedule,
            SchedulerType = j.SchedulerType,
            ScheduledStartAt = j.ScheduledStartAt,
            StartedCount = state.StartedCount,
            ServerId = serverId,
            NextJobId = j.NextJobId,
        };
    }
}
