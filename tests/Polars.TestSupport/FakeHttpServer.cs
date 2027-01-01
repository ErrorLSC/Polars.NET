using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using System.Text;

namespace Polars.TestSupport;

/// <summary>A request as the fake server saw it.</summary>
public sealed record SeenRequest(string Method, string PathAndQuery, IReadOnlyDictionary<string, string> Headers, string Body = "")
{
    /// <summary>The body's bytes.</summary>
    public byte[] Content { get; init; } = [];
}

/// <summary>
/// An answer of the fake server: a status, a body and headers of its own (<c>Name: value</c> lines). <see cref="Bytes"/>,
/// when set, is the body instead (a binary one); a <c>Content-Length</c> among the headers replaces the body's (a HEAD's).
/// </summary>
public sealed record FakeAnswer(int Status, string Body = "", IReadOnlyList<string>? Headers = null)
{
    public byte[]? Bytes { get; init; }
}

/// <summary>
/// A loopback HTTP/1.1 server answering with <c>respond</c> (status and body), for metadata services and token
/// endpoints that only exist in a cloud. It reads requests leniently (a PUT without a length is fine, as real
/// metadata services take it) and closes every connection after one answer.
/// </summary>
public sealed class FakeHttpServer : IDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly Func<SeenRequest, FakeAnswer> _respond;
    private volatile bool _stopped;

    private readonly X509Certificate2? _certificate;

    /// <param name="respond">The answer to a request.</param>
    /// <param name="certificate">The server certificate (with its key) for https, or null for http.</param>
    public FakeHttpServer(Func<SeenRequest, (int Status, string Body)> respond, X509Certificate2? certificate = null)
        : this(request => { var (status, body) = respond(request); return new FakeAnswer(status, body); }, certificate)
    {
    }

    /// <param name="answer">The answer to a request, with headers of its own.</param>
    /// <param name="certificate">The server certificate (with its key) for https, or null for http.</param>
    public FakeHttpServer(Func<SeenRequest, FakeAnswer> answer, X509Certificate2? certificate = null)
    {
        _respond = answer;
        _certificate = certificate;
        _listener.Start();
        Url = $"{(certificate is null ? "http" : "https")}://127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}";
        new Thread(Serve) { IsBackground = true }.Start();
    }

    /// <summary>The server's address, without a trailing slash.</summary>
    public string Url { get; }

    /// <summary>Headers every answer carries, as <c>Name: value</c> lines.</summary>
    public string[] ResponseHeaders { get; init; } = [];

    /// <summary>The requests seen so far, in order.</summary>
    public ConcurrentQueue<SeenRequest> Requests { get; } = new();

    private void Serve()
    {
        while (!_stopped)
        {
            TcpClient client;
            try
            {
                client = _listener.AcceptTcpClient();
            }
            catch (Exception e) when (e is SocketException or ObjectDisposedException or InvalidOperationException)
            {
                return;
            }
            ThreadPool.QueueUserWorkItem(_ => Handle(client));
        }
    }

    private void Handle(TcpClient client)
    {
        using (client)
        {
            try
            {
                Stream stream = client.GetStream();
                if (_certificate is not null) stream = Secure(stream);
                Serve(stream);
            }
            catch (Exception)
            {
                // The client went away (or refused the certificate), or the server is stopping: a stand-in never
                // takes the test process down.
            }
        }
    }

    private SslStream Secure(Stream stream)
    {
        var ssl = new SslStream(stream);
        ssl.AuthenticateAsServer(new SslServerAuthenticationOptions
        {
            ServerCertificateContext = SslStreamCertificateContext.Create(_certificate!, Intermediates, offline: true),
        });
        return ssl;
    }

    private void Serve(Stream stream)
    {
        string head = ReadHead(stream);
        string[] lines = head.Split("\r\n");
        string[] requestLine = lines[0].Split(' ');
        if (requestLine.Length < 2) return; // the client went away before asking
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (string line in lines.Skip(1))
        {
            int colon = line.IndexOf(':');
            if (colon > 0) headers[line[..colon].Trim()] = line[(colon + 1)..].Trim();
        }
        byte[] content = [];
        if (headers.TryGetValue("Content-Length", out string? length) && int.Parse(length) is > 0 and var n)
        {
            content = new byte[n];
            stream.ReadExactly(content);
        }

        var seen = new SeenRequest(requestLine[0], requestLine[1], headers, Encoding.UTF8.GetString(content)) { Content = content };
        Requests.Enqueue(seen);
        if (seen.Method == "CONNECT" && TunnelCertificate is { } tunnel)
        {
            // A proxy's tunnel: agree, then play the destination itself over TLS on the same connection.
            stream.Write(Encoding.ASCII.GetBytes("HTTP/1.1 200 Connection established\r\n\r\n"));
            var ssl = new SslStream(stream);
            ssl.AuthenticateAsServer(tunnel);
            Serve(ssl);
            return;
        }
        FakeAnswer answer = _respond(seen);
        var (status, body, own) = answer;
        byte[] bytes = answer.Bytes ?? Encoding.UTF8.GetBytes(body);
        string extra = string.Concat(ResponseHeaders.Concat(own ?? []).Select(h => h + "\r\n"));
        bool ownLength = own?.Any(h => h.StartsWith("Content-Length:", StringComparison.OrdinalIgnoreCase)) == true;
        string contentLength = ownLength ? "" : $"Content-Length: {bytes.Length}\r\n";
        string response = $"HTTP/1.1 {status} {(HttpStatusCode)status}\r\n{contentLength}{extra}Connection: close\r\n\r\n";
        stream.Write(Encoding.ASCII.GetBytes(response));
        stream.Write(bytes);
        stream.Flush();
    }

    /// <summary>The authorities between the certificate and its root, sent with it (null: the certificate alone).</summary>
    public X509Certificate2Collection? Intermediates { get; init; }

    /// <summary>The certificate a proxy's tunnel presents as its destination (null: CONNECT is answered as any request).</summary>
    public X509Certificate2? TunnelCertificate { get; init; }

    private static string ReadHead(Stream stream)
    {
        var head = new List<byte>();
        int b;
        while ((b = stream.ReadByte()) >= 0)
        {
            head.Add((byte)b);
            int c = head.Count;
            if (c >= 4 && head[c - 4] == '\r' && head[c - 3] == '\n' && head[c - 2] == '\r' && head[c - 1] == '\n') break;
        }
        return Encoding.ASCII.GetString([.. head], 0, Math.Max(0, head.Count - 4));
    }

    public void Dispose()
    {
        _stopped = true;
        _listener.Stop();
    }
}
