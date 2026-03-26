using Confluent.Kafka;

namespace MatchMaking.Service.Services;

public sealed class KafkaProducerService : IDisposable
{
    private readonly IProducer<Null, string> _producer;
    private readonly ILogger<KafkaProducerService> _logger;
    private const string Topic = "matchmaking.request";

    public KafkaProducerService(IConfiguration configuration, ILogger<KafkaProducerService> logger)
    {
        _logger = logger;
        var config = new ProducerConfig
        {
            BootstrapServers = configuration["Kafka:BootstrapServers"] ?? "localhost:9092"
        };
        _producer = new ProducerBuilder<Null, string>(config).Build();
    }

    public async Task ProduceAsync(string userId)
    {
        try
        {
            await _producer.ProduceAsync(Topic, new Message<Null, string> { Value = userId });
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to produce matchmaking request for user {UserId}", userId);
            throw;
        }
    }

    public void Dispose() => _producer.Dispose();
}
