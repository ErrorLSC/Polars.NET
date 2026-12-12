namespace Kaminari.Seseragi.Lakehouse.Storage;

/// <summary>
/// The storage option keys code hands credentials and settings over by (a catalog's vended credentials, renewed
/// credentials, a signer's store): one name of each, the one the stores' settings read first (<c>S3Settings</c>,
/// <c>AzureSettings</c>, <c>GcsSettings</c> list the aliases users may give too).
/// </summary>
internal static class StorageOptionKeys
{
    public const string AwsAccessKeyId = "aws_access_key_id";
    public const string AwsSecretAccessKey = "aws_secret_access_key";
    public const string AwsSessionToken = "aws_session_token";
    public const string AwsRegion = "aws_region";
    public const string AwsEndpoint = "aws_endpoint";
    public const string AwsAllowHttp = "aws_allow_http";
    public const string AwsVirtualHostedStyle = "aws_virtual_hosted_style_request";
    public const string AzureSasToken = "azure_storage_sas_token";
    public const string AzureAccountName = "azure_storage_account_name";
    public const string AzureAccountKey = "azure_storage_account_key";
    public const string GoogleOAuthToken = "google_oauth_token";
}
