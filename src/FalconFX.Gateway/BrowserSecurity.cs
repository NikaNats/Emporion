using System.Collections.Frozen;
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using FalconFX.ServiceDefaults;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.AspNetCore.StaticFiles;
using Microsoft.Extensions.FileProviders;

namespace FalconFX.Gateway;

/// <summary>What only browsers need: a script policy, an origin check and a session cookie.</summary>
internal static partial class BrowserSecurity
{
    /// <summary>For everything that is not a page.</summary>
    public const string DefaultPolicy = "default-src 'none'; base-uri 'none'; frame-ancestors 'none'";

    /// <summary>The prefix makes browsers insist on Secure, Path=/ and no Domain.</summary>
    public const string SessionCookie = "__Host-falconfx";

    /// <summary>Browsers silently drop cookies above 4,096 bytes, name and attributes included.</summary>
    private const int MaxTokenLength = 3_800;

    private static PagePolicy? _page;

    private sealed record PagePolicy(DateTimeOffset LastModified, string Policy);

    [GeneratedRegex("<(script|style)(?: type=\"module\")?>(.*?)</\\1>", RegexOptions.Singleline)]
    private static partial Regex InlineBlocks();

    /// <summary>
    ///     Allows exactly the inline script and style that the page contains, by their hashes, so
    ///     that index.html can stay a single file and injected code still does not run.
    /// </summary>
    public static string PolicyFor(string html)
    {
        var hashes = InlineBlocks().Matches(html).ToLookup(
            block => block.Groups[1].Value,
            // Browsers hash the text after normalizing line ends.
            block => $" 'sha256-{Convert.ToBase64String(SHA256.HashData(
                Encoding.UTF8.GetBytes(block.Groups[2].Value.ReplaceLineEndings("\n"))))}'");

        return "default-src 'none'; connect-src 'self'; img-src data:; form-action 'self'; " +
               $"script-src 'self'{string.Concat(hashes["script"])}; style-src{string.Concat(hashes["style"])}; " +
               "base-uri 'none'; frame-ancestors 'none'; require-trusted-types-for 'script'; trusted-types 'none'";
    }

    /// <summary>Headers of static files. The policy is computed again when the page changes.</summary>
    public static void PrepareResponse(StaticFileResponseContext context)
    {
        var headers = context.Context.Response.Headers;
        if (!context.File.Name.EndsWith(".html", StringComparison.OrdinalIgnoreCase))
        {
            // The page asks for a library together with its version (?v=), so it never changes.
            headers.CacheControl = context.Context.Request.Query.ContainsKey("v")
                ? "public, max-age=31536000, immutable"
                : "no-cache";
            return;
        }

        headers.CacheControl = "no-cache";
        headers.ContentSecurityPolicy = PolicyFor(context.File);
    }

    private static string PolicyFor(IFileInfo file)
    {
        if (_page is { } page && page.LastModified == file.LastModified) return page.Policy;

        using var reader = new StreamReader(file.CreateReadStream());
        var policy = PolicyFor(reader.ReadToEnd());
        _page = new PagePolicy(file.LastModified, policy);
        return policy;
    }

    /// <summary>
    ///     CORS does not apply to WebSockets: without this check any website could open one with the
    ///     visitor's cookie. The page's own origin is always allowed. Clients that are not browsers
    ///     send no Origin header.
    /// </summary>
    public static void UseWebSocketOriginCheck(this WebApplication app, IEnumerable<string> allowedOrigins)
    {
        var allowed = allowedOrigins.Select(o => o.TrimEnd('/')).ToFrozenSet(StringComparer.OrdinalIgnoreCase);
        app.Use((context, next) =>
        {
            // The feature is not there yet, so look at the headers (HTTP/1.1) and the method (HTTP/2).
            var isWebSocket = HttpMethods.IsConnect(context.Request.Method) ||
                              context.Request.Headers.Upgrade.Count > 0;
            var origin = context.Request.Headers.Origin.ToString();
            if (!isWebSocket || origin.Length == 0 || allowed.Contains(origin) || IsOwn(origin, context.Request.Host))
                return next(context);

            context.Response.StatusCode = StatusCodes.Status403Forbidden;
            return Task.CompletedTask;
        });
    }

    // Without the scheme, because a proxy may have ended TLS.
    private static bool IsOwn(string origin, HostString host)
        => Uri.TryCreate(origin, UriKind.Absolute, out var uri) &&
           string.Equals(uri.Authority, new Uri($"{uri.Scheme}://{host.Value}").Authority,
               StringComparison.OrdinalIgnoreCase);

    /// <summary>Accepts the session cookie where a request brings no token of its own.</summary>
    public static void AddBrowserSession(this IServiceCollection services)
        => services.PostConfigure<JwtBearerOptions>(JwtBearerDefaults.AuthenticationScheme, options =>
        {
            var readToken = options.Events.OnMessageReceived;
            options.Events.OnMessageReceived = async context =>
            {
                await readToken(context);
                if (string.IsNullOrEmpty(context.Token) && context.Request.Headers.Authorization.Count == 0)
                    context.Token = context.Request.Cookies[SessionCookie];
            };
        });

    /// <summary>
    ///     POST exchanges a bearer token for a cookie that scripts cannot read, so the token is
    ///     neither in browser storage nor in URLs. DELETE signs out.
    /// </summary>
    public static void MapBrowserSession(this WebApplication app)
    {
        var options = new CookieOptions
        {
            HttpOnly = true, Secure = true, SameSite = SameSiteMode.Strict, Path = "/", IsEssential = true
        };

        app.MapPost("/session", async (HttpContext context) =>
        {
            // Only the header counts. Other sites cannot send it, which also rules out CSRF.
            const string scheme = "Bearer ";
            var header = context.Request.Headers.Authorization.ToString();
            if (!header.StartsWith(scheme, StringComparison.OrdinalIgnoreCase)) return Results.Unauthorized();

            var ticket = await context.AuthenticateAsync();
            if (!ticket.Succeeded) return Results.Unauthorized();

            var token = header[scheme.Length..].Trim();
            if (token.Length > MaxTokenLength)
                return Results.Problem("The token is too large for a cookie.", statusCode: 413);

            var expires = ticket.Properties?.ExpiresUtc;
            context.Response.Cookies.Append(SessionCookie, token, new CookieOptions(options) { Expires = expires });
            return Results.Ok(new { ExpiresAt = expires?.ToUnixTimeMilliseconds() });
        }).RequireAuthorization().RequireRateLimiting(RateLimitingExtensions.EdgePolicyName);

        app.MapDelete("/session", (HttpContext context) =>
        {
            context.Response.Cookies.Delete(SessionCookie, options);
            return Results.NoContent();
        }).RequireRateLimiting(RateLimitingExtensions.EdgePolicyName);
    }
}
