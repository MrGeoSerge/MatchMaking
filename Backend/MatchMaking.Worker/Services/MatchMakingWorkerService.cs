using Confluent.Kafka;
using MatchMaking.Worker.Models;
using StackExchange.Redis;
using System.Text.Json;

namespace MatchMaking.Worker.Services;

public sealed class MatchMakingWorkerService : BackgroundService
{
    private readonly IConfiguration _configuration;
    private readonly IConnectionMultiplexer _redis;
    private readonly ILogger<MatchMakingWorkerService> _logger;

    private const string RequestTopic = "matchmaking.request";
    private const string CompleteTopic = "matchmaking.complete";
    private const string QueueKey = "matchmaking:queue";

    // Atomically pushes a player and pops N players if the queue is full.
    // Returns the matched player list, or nil/false if not enough players yet.
    private const string MatchLuaScript = @"
        redis.call('RPUSH', KEYS[1], ARGV[1])
        local len = redis.call('LLEN', KEYS[1])
        if len >= tonumber(ARGV[2]) then
            local players = {}
            for i = 1, tonumber(ARGV[2]) do
                players[i] = redis.call('LPOP', KEYS[1])
            end
            return players
        end
        return false
    ";

    public MatchMakingWorkerService(
        IConfiguration configuration,
        IConnectionMultiplexer redis,
        ILogger<MatchMakingWorkerService> logger)
    {
        _configuration = configuration;
        _redis = redis;
        _logger = logger;
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.Run(() => RunAsync(stoppingToken), stoppingToken);

    private async Task RunAsync(CancellationToken stoppingToken)
    {
        var bootstrapServers = _configuration["Kafka:BootstrapServers"] ?? "localhost:9092";
        var matchSize = _configuration.GetValue<int>("MatchMaking:MatchSize", 3);

        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = "matchmaking-workers",
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        var producerConfig = new ProducerConfig
        {
            BootstrapServers = bootstrapServers
        };

        using var consumer = new ConsumerBuilder<Ignore, string>(consumerConfig).Build();
        using var producer = new ProducerBuilder<Null, string>(producerConfig).Build();

        consumer.Subscribe(RequestTopic);
        _logger.LogInformation("MatchMaking worker started, waiting for players...");

        var db = _redis.GetDatabase();

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                while (!stoppingToken.IsCancellationRequested)
                {
                    var result = consumer.Consume(TimeSpan.FromMilliseconds(200));
                    if (result is null) continue;

                    var userId = result.Message.Value;

                    if (string.IsNullOrWhiteSpace(userId))
                    {
                        _logger.LogWarning("Received empty userId in matchmaking request");
                        continue;
                    }

                    _logger.LogInformation("Player {UserId} joined matchmaking queue", userId);

                    try
                    {
                        var scriptResult = await db.ScriptEvaluateAsync(
                            MatchLuaScript,
                            new RedisKey[] { QueueKey },
                            new RedisValue[] { userId, matchSize });

                        if (scriptResult.IsNull) continue;

                        var rawPlayers = (RedisValue[]?)scriptResult;
                        if (rawPlayers is null) continue;

                        var matchedPlayers = rawPlayers
                            .Select(v => v.ToString())
                            .Where(s => !string.IsNullOrEmpty(s))
                            .ToArray();

                        if (matchedPlayers.Length == 0) continue;

                        var matchId = Guid.NewGuid().ToString();
                        var message = new MatchCompleteMessage(matchId, matchedPlayers);
                        var json = JsonSerializer.Serialize(message);

                        await producer.ProduceAsync(CompleteTopic, new Message<Null, string> { Value = json });

                        _logger.LogInformation(
                            "Match {MatchId} formed with {PlayerCount} players: {Players}",
                            matchId, matchedPlayers.Length, string.Join(", ", matchedPlayers));
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Error processing matchmaking for user {UserId}", userId);
                    }
                }
            }
            catch (ConsumeException ex) when (!stoppingToken.IsCancellationRequested)
            {
                _logger.LogWarning(ex, "Kafka consume error (topic may not exist yet), retrying in 3 seconds...");
                try { await Task.Delay(3000, stoppingToken); } catch (OperationCanceledException) { break; }
            }
            catch (OperationCanceledException) { break; }
        }

        consumer.Close();
    }
}
