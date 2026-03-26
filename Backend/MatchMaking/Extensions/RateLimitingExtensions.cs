using System.Threading.RateLimiting;

namespace MatchMaking.Service.Extensions;

public static class RateLimitingExtensions
{
    public static IServiceCollection AddMatchMakingRateLimiter(this IServiceCollection services)
    {
        services.AddRateLimiter(options =>
        {
            options.AddPolicy("per-user", context =>
            {
                var userId = context.Request.Query["userId"].ToString();
                var key = string.IsNullOrWhiteSpace(userId) ? "__anonymous__" : userId;

                return RateLimitPartition.GetFixedWindowLimiter(key, _ => new FixedWindowRateLimiterOptions
                {
                    PermitLimit = 1,
                    Window = TimeSpan.FromMilliseconds(100),
                    QueueLimit = 0
                });
            });

            options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;
        });

        return services;
    }
}
