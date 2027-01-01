using System.Diagnostics;
using System.Globalization;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Storage.Http;

namespace Kaminari.Seseragi.Lakehouse.Storage.Azure;

/// <summary>
/// OAuth tokens for Azure Storage as the object_store library fetches them: Microsoft Entra ID with a client secret
/// or a federated token (workload identity), the managed identity endpoint, or the Azure CLI. Tokens are fetched
/// when first needed, never when a store is opened.
/// </summary>
internal static class AzureCredentialSources
{
    private static readonly byte[][] ExpiresOn = JsonFields.Names("access_token", "expires_on");
    private static readonly byte[][] CliNames = JsonFields.Names("accessToken", "tokenType", "expiresOn");

    /// <summary>The scope of storage tokens.</summary>
    internal const string StorageScope = "https://storage.azure.com/.default";

    /// <summary>The Entra ID host of the public cloud.</summary>
    internal const string PublicAuthorityHost = "https://login.microsoftonline.com";

    /// <summary>The managed identity endpoint of Azure VMs.</summary>
    internal const string DefaultMsiEndpoint = "http://169.254.169.254/metadata/identity/oauth2/token";

    /// <summary>The token endpoint of a tenant.</summary>
    internal static string TokenUrl(string? authorityHost, string tenantId) =>
        $"{authorityHost ?? PublicAuthorityHost}/{tenantId}/oauth2/v2.0/token";

    /// <summary>A service principal with a client secret (client credentials grant).</summary>
    public static CachedCredential<string> ClientSecret(string tokenUrl, string clientId, string clientSecret, RetrySettings retry, Func<DateTimeOffset>? clock = null, HttpOptions? http = null) =>
        new((async, ct) => OAuthAsync(tokenUrl, [new("client_id", clientId), new("client_secret", clientSecret)], retry, clock, http, async, ct), clock: clock)
        {
            Origin = $"client secret of {clientId} at {tokenUrl}",
        };

    /// <summary>Workload identity: the federated token the file holds (read for every fetch) as the client assertion.</summary>
    public static CachedCredential<string> WorkloadIdentity(string tokenUrl, string clientId, string tokenFile, RetrySettings retry, Func<DateTimeOffset>? clock = null, HttpOptions? http = null) =>
        new((async, ct) =>
        {
            string assertion = TokenSources.ReadTokenFile(tokenFile, "federated token");
            return OAuthAsync(tokenUrl,
            [
                new("client_id", clientId),
                new("client_assertion_type", "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"),
                new("client_assertion", assertion),
            ], retry, clock, http, async, ct);
        }, clock: clock)
        {
            Origin = $"workload identity of {clientId} at {tokenUrl}",
        };

    private static async ValueTask<Temporary<string>> OAuthAsync(
        string tokenUrl, List<KeyValuePair<string, string>> form, RetrySettings retry, Func<DateTimeOffset>? clock, HttpOptions? http,
        bool async, CancellationToken cancellationToken)
    {
        form.Add(new("scope", StorageScope));
        form.Add(new("grant_type", "client_credentials"));
        using HttpAnswer response = await HttpTransport.SendAsync(() =>
        {
            var request = new HttpRequestMessage(HttpMethod.Post, tokenUrl) { Content = new FormUrlEncodedContent(form) };
            request.Headers.TryAddWithoutValidation("Accept", "application/json");
            return request;
        }, retry, alsoRetry: null, metadata: false, http, async, cancellationToken).ConfigureAwait(false);
        if (!response.IsSuccess) throw TokenSources.OAuthFailure(response, "get a token from Microsoft Entra ID");
        return TokenSources.Token(response.Body, "Microsoft Entra ID", clock?.Invoke() ?? DateTimeOffset.UtcNow);
    }

    /// <summary>
    /// A managed identity: the endpoint of Azure VMs (or App Service's, with its identity header). An explicit
    /// identity is chosen by client id, object id or resource id (the last one given wins).
    /// </summary>
    public static CachedCredential<string> ManagedIdentity(
        string endpoint, string? clientId, string? objectId, string? resourceId, string? identityHeader, RetrySettings retry,
        Func<DateTimeOffset>? clock = null, HttpOptions? http = null)
    {
        var query = new List<KeyValuePair<string, string>> { new("api-version", "2019-08-01"), new("resource", "https://storage.azure.com") };
        KeyValuePair<string, string>? identity = null;
        if (clientId is not null) identity = new("client_id", clientId);
        if (objectId is not null) identity = new("object_id", objectId);
        if (resourceId is not null) identity = new("msi_res_id", resourceId);
        if (identity is { } chosen) query.Add(chosen);
        string url = PercentEncoding.AppendQuery(endpoint, query);

        return new(async (async, ct) =>
        {
            using HttpAnswer response = await TokenSources.SendToMachineAsync(() =>
            {
                var request = new HttpRequestMessage(HttpMethod.Get, url);
                request.Headers.TryAddWithoutValidation("metadata", "true");
                if (identityHeader is not null) request.Headers.TryAddWithoutValidation("x-identity-header", identityHeader);
                return request;
            }, $"No Azure credentials are configured, and the managed identity endpoint {endpoint} cannot be reached (not on Azure?)",
                retry, http, async, ct).ConfigureAwait(false);
            if (!response.IsSuccess) throw TokenSources.OAuthFailure(response, "get a token for the managed identity");
            return TokenSources.Token(response.Body, "the managed identity endpoint", ExpiresOn, static (body, f) =>
                (StoreJson.Required(body, f[0], "access_token"), DateTimeOffset.FromUnixTimeSeconds(StoreJson.Integer(body, f[1], "expires_on"))));
        }, clock: clock)
        {
            Origin = $"managed identity at {endpoint}" + (identity is { } id ? $" ({id.Key})" : ""),
        };
    }

    /// <summary>The Azure CLI's token (<c>az account get-access-token</c>), its expiry read in local time.</summary>
    /// <param name="program">The <c>az</c> program (tests use a stand-in).</param>
    /// <param name="clock">The current time.</param>
    public static CachedCredential<string> AzureCli(string? program = null, Func<DateTimeOffset>? clock = null) =>
        new(async (async, ct) =>
        {
            var start = new ProcessStartInfo
            {
                FileName = program ?? (OperatingSystem.IsWindows() ? "cmd" : "az"),
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
            };
            if (program is null && OperatingSystem.IsWindows())
            {
                start.ArgumentList.Add("/C");
                start.ArgumentList.Add("az");
            }
            string[] arguments = ["account", "get-access-token", "--output", "json", "--scope", StorageScope];
            foreach (string argument in arguments)
                start.ArgumentList.Add(argument);

            string output, error;
            int exitCode;
            try
            {
                using Process process = Process.Start(start) ?? throw new StorageException("The Azure CLI could not be started.");
                // Both streams are read at once: a process blocked on a full pipe would never exit. A blocking caller waits for
                // a thread of its own, not for the pool's.
                Task<string> errorText = async
                    ? process.StandardError.ReadToEndAsync(ct)
                    : DedicatedThreads.Run(process.StandardError.ReadToEnd);
                if (async)
                {
                    output = await process.StandardOutput.ReadToEndAsync(ct).ConfigureAwait(false);
                    error = await errorText.ConfigureAwait(false);
                    await process.WaitForExitAsync(ct).ConfigureAwait(false);
                }
                else
                {
                    output = process.StandardOutput.ReadToEnd();
                    error = errorText.GetAwaiter().GetResult();
                    process.WaitForExit();
                }
                exitCode = process.ExitCode;
            }
            catch (System.ComponentModel.Win32Exception e)
            {
                throw new StorageException("The Azure CLI is not installed.", inner: e);
            }
            if (exitCode != 0) throw new StorageException($"The Azure CLI failed: {error.Trim()}");

            return TokenSources.Token(System.Text.Encoding.UTF8.GetBytes(output), "the Azure CLI", CliNames, static (body, f) =>
            {
                string type = StoreJson.Required(body, f[1], "tokenType");
                if (!type.Equals("bearer", StringComparison.OrdinalIgnoreCase))
                    throw new StorageException($"The Azure CLI gave a token of type '{type}', not a bearer token.");
                DateTime local = DateTime.ParseExact(StoreJson.Required(body, f[2], "expiresOn"), "yyyy-MM-dd HH:mm:ss.ffffff",
                    CultureInfo.InvariantCulture, DateTimeStyles.AssumeLocal);
                return (StoreJson.Required(body, f[0], "accessToken"), new DateTimeOffset(local));
            });
        }, clock: clock)
        {
            Origin = "Azure CLI",
        };
}
