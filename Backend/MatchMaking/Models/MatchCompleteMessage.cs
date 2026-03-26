using System.Text.Json.Serialization;

namespace MatchMaking.Service.Models;

public record MatchCompleteMessage(
    [property: JsonPropertyName("matchId")] string MatchId,
    [property: JsonPropertyName("userIds")] string[] UserIds);
