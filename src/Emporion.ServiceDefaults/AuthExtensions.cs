using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Emporion.ServiceDefaults;

public static class AuthExtensions
{
    /// <summary>
    ///     Configures JWT authentication when Auth:Authority is present. In non-Development
    ///     environments the setting is mandatory (fail-fast). In Development without an
    ///     external IdP, endpoints stay anonymous so local Aspire, index.html and E2E tests
    ///     work out of the box instead of returning 500/401.
    /// </summary>
    public static bool AddEmporionJwtAuthentication(this WebApplicationBuilder builder)
    {
        var authority = builder.Configuration["Auth:Authority"];
        var audience = builder.Configuration["Auth:Audience"];

        if (string.IsNullOrWhiteSpace(authority))
        {
            if (!builder.Environment.IsDevelopment())
                throw new InvalidOperationException(
                    "Auth:Authority must be configured in non-development environments.");

            return false;
        }

        builder.Services.AddAuthentication(JwtBearerDefaults.AuthenticationScheme)
            .AddJwtBearer(options =>
            {
                options.Authority = authority;
                options.Audience = audience;
                options.Events = new JwtBearerEvents
                {
                    OnMessageReceived = context =>
                    {
                        if (context.HttpContext.WebSockets.IsWebSocketRequest &&
                            context.Request.Query.TryGetValue("access_token", out var token))
                            context.Token = token;
                        return Task.CompletedTask;
                    }
                };
            });

        builder.Services.AddAuthorization();
        return true;
    }
}
