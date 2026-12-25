using System.Net;
using System.Net.Http.Headers;
using System.Net.WebSockets;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using Emporion.ServiceDefaults;
using FluentAssertions;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;
using Xunit;

namespace Emporion.Gateway.Tests.Unit;

public class BrowserSecurityTests
{
    private static readonly SymmetricSecurityKey Key = new(RandomNumberGenerator.GetBytes(32));

    private static string Token(DateTime expires, int padding = 0) => new JsonWebTokenHandler().CreateToken(
        new SecurityTokenDescriptor
        {
            Subject = new ClaimsIdentity([new Claim("sub", "nick"), new Claim("padding", new string('x', padding))]),
            NotBefore = DateTime.UtcNow.AddHours(-2),
            Expires = expires,
            SigningCredentials = new SigningCredentials(Key, SecurityAlgorithms.HmacSha256)
        });

    private static async Task<WebApplication> StartAsync()
    {
        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.AddEmporionRateLimiting();
        builder.Services.AddAuthentication(JwtBearerDefaults.AuthenticationScheme).AddJwtBearer(options =>
        {
            options.TokenValidationParameters = new TokenValidationParameters
            {
                IssuerSigningKey = Key, ValidateIssuer = false, ValidateAudience = false
            };
            options.Events = new JwtBearerEvents { OnMessageReceived = _ => Task.CompletedTask };
        });
        builder.Services.AddAuthorization();
        builder.Services.AddBrowserSession();

        var app = builder.Build();
        app.UseWebSocketOriginCheck(["https://trading.example/"]);
        app.UseRateLimiter();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBrowserSession();
        app.MapGet("/prices", (ClaimsPrincipal user) => user.FindFirstValue(ClaimTypes.NameIdentifier) ?? "")
            .RequireAuthorization();
        await app.StartAsync(TestContext.Current.CancellationToken);
        return app;
    }

    private static HttpClient Client(WebApplication app)
        => new(new HttpClientHandler { UseCookies = false }) { BaseAddress = new Uri(app.Urls.Single()) };

    private static async Task<HttpResponseMessage> SendAsync(
        HttpClient client, HttpMethod method, string path, string? token = null, string? cookie = null)
    {
        var request = new HttpRequestMessage(method, path);
        if (token is not null) request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        if (cookie is not null) request.Headers.Add("Cookie", cookie);
        return await client.SendAsync(request, TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Session_ShouldExchangeAValidTokenForACookieThatScriptsCannotRead()
    {
        await using var app = await StartAsync();
        using var client = Client(app);

        var response = await SendAsync(client, HttpMethod.Post, "/session", Token(DateTime.UtcNow.AddHours(1)));

        response.StatusCode.Should().Be(HttpStatusCode.OK);
        var cookie = response.Headers.GetValues("Set-Cookie").Single();
        cookie.Should().StartWith("__Host-emporion=").And.ContainEquivalentOf("httponly")
            .And.ContainEquivalentOf("secure").And.ContainEquivalentOf("samesite=strict")
            .And.ContainEquivalentOf("path=/").And.ContainEquivalentOf("expires=");
        var session = cookie[..cookie.IndexOf(';')];
        (await SendAsync(client, HttpMethod.Get, "/prices", cookie: session)).StatusCode.Should().Be(HttpStatusCode.OK);
        (await SendAsync(client, HttpMethod.Get, "/prices")).StatusCode.Should().Be(HttpStatusCode.Unauthorized);

        var signedOut = await SendAsync(client, HttpMethod.Delete, "/session", cookie: session);
        signedOut.Headers.GetValues("Set-Cookie").Single().Should().Contain("1970");
    }

    [Fact]
    public async Task Session_ShouldRefuseEverythingButAValidTokenInTheHeader()
    {
        await using var app = await StartAsync();
        using var client = Client(app);
        var expired = Token(DateTime.UtcNow.AddHours(-1));
        var valid = $"{BrowserSecurity.SessionCookie}={Token(DateTime.UtcNow.AddHours(1))}";

        (await SendAsync(client, HttpMethod.Post, "/session")).StatusCode.Should().Be(HttpStatusCode.Unauthorized);
        (await SendAsync(client, HttpMethod.Post, "/session", expired)).StatusCode.Should().Be(HttpStatusCode.Unauthorized);
        (await SendAsync(client, HttpMethod.Post, "/session", cookie: valid)).StatusCode.Should().Be(HttpStatusCode.Unauthorized);
        (await SendAsync(client, HttpMethod.Post, "/session", Token(DateTime.UtcNow.AddHours(1), 4_000)))
            .StatusCode.Should().Be(HttpStatusCode.RequestEntityTooLarge);
        (await SendAsync(client, HttpMethod.Get, "/prices", expired, valid)).StatusCode.Should().Be(HttpStatusCode.Unauthorized);
    }

    [Theory]
    [InlineData(null, false)]
    [InlineData("own", false)]
    [InlineData("https://trading.example", false)]
    [InlineData("https://evil.example", true)]
    [InlineData("null", true)]
    public async Task WebSocket_ShouldOnlyOpenForKnownOrigins(string? origin, bool isRefused)
    {
        await using var app = await StartAsync();
        var own = app.Urls.Single();
        using var socket = new ClientWebSocket();
        if (origin is not null) socket.Options.SetRequestHeader("Origin", origin == "own" ? own : origin);

        // There is no WebSocket endpoint here, so an accepted request ends with 404 instead of 403.
        var connect = () => socket.ConnectAsync(new Uri(own.Replace("http", "ws") + "/none"), TestContext.Current.CancellationToken);

        (await connect.Should().ThrowAsync<WebSocketException>()).WithMessage(isRefused ? "*403*" : "*404*");
    }

    [Fact]
    public void Policy_ShouldAllowExactlyTheInlineBlocksOfThePage()
    {
        const string script = "\nlet a = 1;\n";
        var hash = $"'sha256-{Convert.ToBase64String(SHA256.HashData(Encoding.UTF8.GetBytes(script)))}'";

        var policy = BrowserSecurity.PolicyFor(
            $"<style>b{{}}</style><script defer src=\"a.js\"></script><script type=\"module\">{script}</script>");

        policy.Should().Contain($"script-src 'self' {hash};").And.NotContain("unsafe");
        BrowserSecurity.PolicyFor($"<script type=\"module\">{script.Replace("\n", "\r\n")}</script>").Should().Contain(hash);
    }
}
