using MatchMaking.Service.Extensions;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddControllers();
builder.Services.AddOpenApi();
builder.Services.AddRedis(builder.Configuration);
builder.Services.AddKafka();
builder.Services.AddMatchMakingRateLimiter();

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.UseRateLimiter();
app.UseAuthorization();
app.MapControllers();

app.Run();
