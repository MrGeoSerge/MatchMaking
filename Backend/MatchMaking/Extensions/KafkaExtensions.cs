using MatchMaking.Service.Services;

namespace MatchMaking.Service.Extensions;

public static class KafkaExtensions
{
    public static IServiceCollection AddKafka(this IServiceCollection services)
    {
        services.AddSingleton<KafkaProducerService>();
        services.AddHostedService<KafkaConsumerService>();

        return services;
    }
}
