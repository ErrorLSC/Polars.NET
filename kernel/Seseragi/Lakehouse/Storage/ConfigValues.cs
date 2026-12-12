using System.Collections.Frozen;

namespace Kaminari.Seseragi.Lakehouse.Storage;

/// <summary>Configuration values read as the Rust <c>object_store</c> library reads them.</summary>
internal static class ConfigValues
{
    /// <summary>The HTTP client keys every store accepts (each store also takes them behind its own prefix).</summary>
    public static readonly string[] ClientKeys =
    [
        "allow_http", "allow_invalid_certificates", "connect_timeout", "default_content_type", "http1_only",
        "http2_only", "http2_keep_alive_interval", "http2_keep_alive_timeout", "http2_keep_alive_while_idle",
        "http2_max_frame_size", "pool_idle_timeout", "pool_max_idle_per_host", "proxy_url", "proxy_ca_certificate",
        "proxy_excludes", "randomize_addresses", "timeout", "user_agent",
    ];

    /// <summary>Client keys that change nothing for the managed clients.</summary>
    public static readonly string[] HarmlessClientKeys =
    [
        "allow_http", "user_agent", "timeout", "connect_timeout", "default_content_type", "http1_only", "http2_only",
        "http2_keep_alive_interval", "http2_keep_alive_timeout", "http2_keep_alive_while_idle", "http2_max_frame_size",
        "pool_idle_timeout", "pool_max_idle_per_host", "randomize_addresses",
    ];

    /// <summary>
    /// A store's key names: each canonical key by every spelling object_store accepts, case ignored (as the library
    /// lower-cases a key before it reads it), and the HTTP client keys as they are and behind <paramref name="clientPrefix"/>.
    /// </summary>
    public static FrozenDictionary<string, string> Aliases(string clientPrefix, params (string Canonical, string[] Names)[] keys)
    {
        var map = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var (canonical, names) in keys)
            foreach (string name in names) map[name] = canonical;
        foreach (string client in ClientKeys)
        {
            map.TryAdd(client, client);
            map.TryAdd(clientPrefix + client, client);
        }
        return map.ToFrozenDictionary(StringComparer.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Adds the pairs whose names are store keys to <paramref name="config"/> by their canonical key, over what it
    /// holds; with <paramref name="variablePrefix"/> (<c>AWS_</c>, <c>AZURE_</c>, <c>GOOGLE_</c>), only the names that
    /// start with it as written (environment variables).
    /// </summary>
    public static void Add(
        Dictionary<string, string> config, IEnumerable<KeyValuePair<string, string>> pairs, FrozenDictionary<string, string> aliases,
        string? variablePrefix = null)
    {
        foreach (var (name, value) in pairs)
        {
            if ((variablePrefix is null || name.StartsWith(variablePrefix, StringComparison.Ordinal))
                && aliases.TryGetValue(name, out string? key))
                config[key] = value;
        }
    }

    /// <summary>The first key of <paramref name="config"/> (with its value) a client does not serve, or null.</summary>
    public static string? FirstUnserved(Dictionary<string, string> config, Func<string, string, bool> served)
    {
        foreach (var (key, value) in config)
            if (!served(key, value)) return key;
        return null;
    }

    /// <summary>A boolean (<c>true/false</c>, <c>1/0</c>, <c>on/off</c>, <c>yes/no</c>, <c>y/n</c>), or null when the value is none.</summary>
    public static bool? Bool(string value) => value.ToLowerInvariant() switch
    {
        "1" or "true" or "on" or "yes" or "y" => true,
        "0" or "false" or "off" or "no" or "n" => false,
        _ => null,
    };

    public static bool IsTrue(string? value) => value is not null && Bool(value) == true;

    public static bool IsFalse(string? value) => value is not null && Bool(value) == false;
}
