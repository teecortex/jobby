using Jobby.Core.Interfaces.Configuration;

namespace Jobby.InMemory.ConfigurationExtensions;

public static class JobbyInMemoryConfigurationExtensions
{
    public static IJobbyComponentsConfigurable UseInMemory(this IJobbyComponentsConfigurable opts)
    {
        opts.UseStorage(new InMemoryJobbyStorage());
        return opts;
    }
}
