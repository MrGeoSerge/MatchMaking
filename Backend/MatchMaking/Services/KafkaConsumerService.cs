using Confluent.Kafka;
using MatchMaking.Service.Models;
using StackExchange.Redis;
using System.Text.Json;

namespace MatchMaking.Service.Services;

public sealed class KafkaConsumerService : BackgroundService
{
    private readonly IConfiguration _configuration;
    private readonly IConnectionMultiplexer _redis;
    private readonly ILogger<KafkaConsumerService> _logger;
    private const string Topic = "matchmaking.complete";

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNameCaseInsensitive = true
    };

    public KafkaConsumerService(
        IConfiguration configuration,
        IConnectionMultiplexer redis,
        ILogger<KafkaConsumerService> logger)
    {
        _configuration = configuration;
        _redis = redis;
        _logger = logger;
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.Run(() => ConsumeAsync(stoppingToken), stoppingToken);

    private async Task ConsumeAsync(CancellationToken stoppingToken)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = _configuration["Kafka:BootstrapServers"] ?? "localhost:9092",
            GroupId = "matchmaking-service",
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();
        consumer.Subscribe(Topic);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                while (!stoppingToken.IsCancellationRequested)
                {
                    var result = consumer.Consume(TimeSpan.FromMilliseconds(200));
                    if (result is null) continue;

                    try
                    {
                        var message = JsonSerializer.Deserialize<MatchCompleteMessage>(result.Message.Value, JsonOptions);
                        if (message is null)
                        {
                            _logger.LogWarning("Received null or unparseable match complete message");
                            continue;
                        }

                        var db = _redis.GetDatabase();
                        var serialized = JsonSerializer.Serialize(new MatchResult(message.MatchId, message.UserIds));

                        foreach (var userId in message.UserIds)
                        {
                            await db.StringSetAsync($"match:{userId}", serialized);
                        }

                        _logger.LogInformation(
                            "Match {MatchId} stored for {UserCount} users: {UserIds}",
                            message.MatchId, message.UserIds.Length, string.Join(", ", message.UserIds));
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Error processing match complete message");
                    }
                }
            }
            catch (ConsumeException ex) when (!stoppingToken.IsCancellationRequested)
            {
                _logger.LogWarning(ex, "Kafka consume error (topic may not exist yet), retrying in 3 seconds");
                try { await Task.Delay(3000, stoppingToken); } catch (OperationCanceledException) { break; }
            }
            catch (OperationCanceledException) { break; }
        }

        consumer.Close();
    }
}
