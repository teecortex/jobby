using Jobby.Core.Models;

namespace Jobby.InMemory;

internal class JobInMemoryModel
{
    public required JobCreationModel Job { get; init; }
    public int StartedCount { get; set; }
}
