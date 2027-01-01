# Kaminari.Seseragi.Lakehouse.Storage.Gcs

Google Cloud Storage: the client of a bucket, the settings read from configuration keys, and the sources of OAuth tokens.

## Which one to use

| You need | Use |
|---|---|
| A table on Google Cloud Storage | `CloudStorage.TryOpen` (in the folder above), which uses all of this |
| The settings from keys, environment and key files | `GcsSettings.Resolve` |
| Requests to one bucket | `GcsClient` |
| A token from a service account key | `ServiceAccountKey.Parse`, `ServiceAccountToken.Shared` |
| A token from the metadata server or a gcloud user | `GcsCredentialSources.MetadataServer`, `AuthorizedUser` |

## Files

| File | What it holds |
|---|---|
| `GcsClient.cs` | `GcsClient`: objects read, written, listed and deleted; multipart and resumable uploads; listings parsed. |
| `GcsSettings.cs` | `GcsSettings`: key names and aliases, base URL, and which credentials are used. |
| `GcsCredentialSources.cs` | Tokens of the metadata server, and of a gcloud user's refresh token. |
| `ServiceAccountToken.cs` | `ServiceAccountKey`, `ServiceAccountToken`: tokens a service account signs itself, without a token server. |

## Rules

* **Two protocols, one host.** Requests use the JSON API; uploads in parts that replace an object use the XML API's multipart
  uploads (S3's protocol).
* **An upload that creates is a resumable one.** Multipart uploads take no preconditions; a resumable upload checks
  `ifGenerationMatch=0` when it finishes, but takes its parts in order, one at a time (`MaxConcurrency`).
* **The service may keep less than was sent** of a resumable upload's chunk: it says how much, and the rest is sent again.
* **A version is a generation**, not an ETag.
* **In the JSON API an object's name is one path segment**, its slashes encoded; in the XML API it is a path.
* **`skip_signature` is about reads**: uploads and deletes keep their token.
* **A static OAuth token closes the environment**: with one given, `GOOGLE_*` variables and application default credentials are
  not read.
