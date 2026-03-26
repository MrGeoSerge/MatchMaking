using MatchMaking.Service.Models;
using MatchMaking.Service.Services;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.RateLimiting;
using StackExchange.Redis;
using System.Text.Json;

namespace MatchMaking.Service.Controllers;

[ApiController]
[Route("matchmaking")]
public class MatchMakingController : ControllerBase
{
    private readonly KafkaProducerService _producer;
    private readonly IConnectionMultiplexer _redis;
    private readonly ILogger<MatchMakingController> _logger;

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNameCaseInsensitive = true
    };

    public MatchMakingController(
        KafkaProducerService producer,
        IConnectionMultiplexer redis,
        ILogger<MatchMakingController> logger)
    {
        _producer = producer;
        _redis = redis;
        _logger = logger;
    }

    /// <summary>Submit a match search request for a user.</summary>
    [HttpPost("search")]
    [EnableRateLimiting("per-user")]
    public async Task<IActionResult> Search([FromQuery] string? userId)
    {
        if (string.IsNullOrWhiteSpace(userId))
            return BadRequest("userId is required");

        await _producer.ProduceAsync(userId);
        _logger.LogInformation("Match search request queued for user {UserId}", userId);
        return NoContent();
    }

    /// <summary>Retrieve match information for the user's last successful search.</summary>
    [HttpGet("match")]
    public async Task<IActionResult> GetMatch([FromQuery] string? userId)
    {
        if (string.IsNullOrWhiteSpace(userId))
            return BadRequest("userId is required");

        var db = _redis.GetDatabase();
        var value = await db.StringGetAsync($"match:{userId}");

        if (value.IsNullOrEmpty)
        {
            _logger.LogInformation("Match not found for user {UserId}", userId);
            return NotFound();
        }

        var result = JsonSerializer.Deserialize<MatchResult>(value.ToString(), JsonOptions);
        return Ok(result);
    }
}
