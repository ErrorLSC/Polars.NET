using Kaminari.Seseragi.Lakehouse.Storage.Azure;
using Kaminari.Seseragi.Lakehouse.Storage.S3;

namespace Kaminari.Seseragi.Lakehouse.Storage;

/// <summary>
/// Storage credentials handed in from outside, as a catalog vends them: object-store configuration keys
/// (<c>aws_access_key_id</c>, <c>aws_secret_access_key</c>, <c>aws_session_token</c>; <c>azure_storage_sas_token</c>;
/// <c>google_oauth_token</c>) and the time they stop working.
/// </summary>
/// <param name="Options">The credentials as configuration keys.</param>
/// <param name="Expires">When they stop working; null when they do not expire.</param>
public sealed record VendedCredentials(IReadOnlyDictionary<string, string> Options, DateTimeOffset? Expires);

/// <summary>
/// Vended credentials that are fetched again before they expire: once less than a margin of their life is left
/// (half their life, at most five minutes). Every store of a table shares one instance, so the credentials are
/// fetched in one place. When fetching fails while the credentials held are still valid, those are used until
/// they expire (and fetching is tried again at most once a second).
/// </summary>
public sealed class RenewableCredentials
{
    private readonly Renewing<VendedCredentials> _renewing;

    /// <param name="fetch">Fetches fresh credentials; its exceptions are reported to the store that asked.</param>
    /// <param name="initial">Credentials already fetched, used first.</param>
    /// <param name="clock">The current time (tests move it).</param>
    public RenewableCredentials(Func<VendedCredentials> fetch, VendedCredentials? initial = null, Func<DateTimeOffset>? clock = null)
        : this(Blocking(fetch ?? throw new ArgumentNullException(nameof(fetch))), initial, clock)
    {
    }

    /// <param name="fetch">
    /// Fetches fresh credentials, asynchronously or (false) on the calling thread; its exceptions are reported to the
    /// store that asked.
    /// </param>
    /// <param name="initial">Credentials already fetched, used first.</param>
    /// <param name="clock">The current time (tests move it).</param>
    public RenewableCredentials(Func<bool, CancellationToken, ValueTask<VendedCredentials>> fetch, VendedCredentials? initial = null,
        Func<DateTimeOffset>? clock = null)
    {
        _renewing = new(fetch ?? throw new ArgumentNullException(nameof(fetch)), static c => c.Expires, clock ?? (() => DateTimeOffset.UtcNow));
        if (initial is not null) _renewing.Offer(initial);
    }

    /// <summary>
    /// Takes credentials fetched elsewhere (by a new lookup of the same table) when they last longer than the ones
    /// held.
    /// </summary>
    public void Offer(VendedCredentials credentials) => _renewing.Offer(credentials ?? throw new ArgumentNullException(nameof(credentials)));

    /// <summary>Credentials to use now, fetched again when due.</summary>
    /// <param name="renewAt">When to ask again; null when they never expire.</param>
    public VendedCredentials Current(out DateTimeOffset? renewAt) => _renewing.Current(out renewAt);

    /// <summary>
    /// <see cref="Current"/>, asynchronously: a renewal due is awaited (one at a time; those arriving meanwhile take its
    /// result) without holding a thread.
    /// </summary>
    public ValueTask<VendedCredentials> CurrentAsync(CancellationToken cancellationToken) => _renewing.CurrentAsync(cancellationToken);

    private static Func<bool, CancellationToken, ValueTask<VendedCredentials>> Blocking(Func<VendedCredentials> fetch) =>
        (_, _) => ValueTask.FromResult(fetch());

    /// <summary>Whether the credentials held need no renewal now (asking does not fetch).</summary>
    internal bool Fresh(out VendedCredentials? current) => _renewing.Fresh(out current);

    /// <summary>The credentials of one store, made from the vended ones each time those change.</summary>
    internal sealed class Projection<T>(RenewableCredentials source, Func<IReadOnlyDictionary<string, string>, T> make)
        : CredentialSource<T> where T : class
    {
        private readonly object _lock = new();
        private VendedCredentials? _from;
        private T? _value;

        /// <summary>The credentials, a renewal due awaited (see <see cref="RenewableCredentials.CurrentAsync"/>).</summary>
        public override async ValueTask<T> GetAsync(CancellationToken cancellationToken) =>
            Project(await source.CurrentAsync(cancellationToken).ConfigureAwait(false));

        public override T Get() => Project(source.Current(out _));

        private T Project(VendedCredentials current)
        {
            lock (_lock)
            {
                if (!ReferenceEquals(current, _from))
                {
                    _value = make(current.Options);
                    _from = current;
                }
                return _value!;
            }
        }
    }

    internal CredentialSource<AwsCredential> ForS3() => new Projection<AwsCredential>(this, options =>
        Value(options, StorageOptionKeys.AwsAccessKeyId) is { } id && Value(options, StorageOptionKeys.AwsSecretAccessKey) is { } secret
            ? new AwsCredential(id, secret, Value(options, StorageOptionKeys.AwsSessionToken))
            : throw new StorageException("The renewed credentials are not AWS credentials, which the S3 store needs."));

    internal CredentialSource<IReadOnlyList<KeyValuePair<string, string>>> ForAzureSas() =>
        new Projection<IReadOnlyList<KeyValuePair<string, string>>>(this, options =>
        {
            string sas = Value(options, StorageOptionKeys.AzureSasToken)
                ?? throw new StorageException("The renewed credentials are not an Azure SAS token, which the Azure store needs.");
            return AzureSettings.SasAuth(sas, out string? reason) is AzureAuth.Sas parsed
                ? parsed.Pairs
                : throw new StorageException($"The renewed SAS token cannot be used: {reason}.");
        });

    internal CredentialSource<string> ForGcs() => new Projection<string>(this, options =>
        Value(options, StorageOptionKeys.GoogleOAuthToken)
            ?? throw new StorageException("The renewed credentials are not a Google OAuth token, which the GCS store needs."));

    private static string? Value(IReadOnlyDictionary<string, string> options, string key) =>
        options.FirstOrDefault(o => o.Key.Equals(key, StringComparison.OrdinalIgnoreCase)).Value;
}
