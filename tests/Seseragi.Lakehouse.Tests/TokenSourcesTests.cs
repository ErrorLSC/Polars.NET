using System.Buffers;
using System.Net;
using System.Text;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Lakehouse.Storage;
using Kaminari.Seseragi.Lakehouse.Storage.Http;

namespace Seseragi.Lakehouse.Tests;

/// <summary>
/// <see cref="TokenSources"/>: OAuth token answers (expiry as a number or a string of one), answers of another form as
/// storage errors naming the source, and the error text of a refused token request.
/// </summary>
public class TokenSourcesTests
{
    private static readonly DateTimeOffset Now = new(2026, 12, 12, 10, 0, 0, TimeSpan.Zero);

    [Theory]
    [InlineData("""{"access_token":"tA","expires_in":3600,"token_type":"Bearer"}""")]
    [InlineData("""{"token_type":"Bearer","expires_in":"3600","access_token":"tA"}""")]
    public void A_token_answer_gives_the_token_and_its_expiry(string answer)
    {
        var token = TokenSources.Token(Encoding.UTF8.GetBytes(answer), "a test", Now);
        Assert.Equal("tA", token.Value);
        Assert.Equal(Now.AddHours(1), token.Expires);
    }

    [Theory]
    [InlineData("""{"expires_in":3600}""")]
    [InlineData("""{"access_token":"t"}""")]
    [InlineData("""{"access_token":null,"expires_in":3600}""")]
    [InlineData("""{"access_token":1,"expires_in":3600}""")]
    [InlineData("""{"access_token":"t","expires_in":"soon"}""")]
    [InlineData("""{"access_token":"t","expires_in":1.5}""")]
    [InlineData("""["t"]""")]
    [InlineData("""{"access_token":"t",""")]
    [InlineData("<html/>")]
    public void An_answer_of_another_form_is_a_storage_error_naming_the_source(string answer)
    {
        var e = Assert.Throws<StorageException>(() => TokenSources.Token(Encoding.UTF8.GetBytes(answer), "a test", Now));
        Assert.Equal("The answer of a test is not a valid token.", e.Message);
        Assert.NotNull(e.InnerException);
    }

    [Theory]
    [InlineData("""{"error":"invalid_client","error_description":"AADSTS7000215: Invalid client secret.\r\nTrace ID: 1"}""", ": AADSTS7000215: Invalid client secret.")]
    [InlineData("""{"error":"invalid_grant"}""", ": invalid_grant")]
    [InlineData("""{"error":{"code":400}}""", ".")]
    [InlineData("""[1]""", ".")]
    [InlineData("Bad Gateway\nmore", ": Bad Gateway")]
    [InlineData("", ".")]
    public void A_refused_token_request_says_what_the_service_said(string answer, string said)
    {
        var body = new NativeBufferWriter(16); // the answer owns it
        body.Write(Encoding.UTF8.GetBytes(answer));
        using var message = new HttpResponseMessage(HttpStatusCode.BadRequest);
        using var response = new StoreResponse(HttpStatusCode.BadRequest, message.Headers, message.Content.Headers, body, retried: false);
        Assert.Equal($"Failed to get a token: HTTP 400{said}", TokenSources.OAuthFailure(response, "get a token").Message);
    }
}
