# Kaminari.Seseragi.Lakehouse.Storage.S3

Amazon S3 and the stores that speak its protocol: the client of a bucket over the REST API, Signature Version 4, the
settings read from configuration keys, and the sources of AWS credentials. The signature and the credentials also serve
Iceberg REST catalogs on AWS (`RestSigV4Auth`).

## Which one to use

| You need | Use |
|---|---|
| A table on S3 | `CloudStorage.TryOpen` (in the folder above), which uses all of this |
| The settings of a bucket from keys, environment and `~/.aws` | `S3Settings.ResolveAsync` (looks the region up when nothing names it), blocking `S3Settings.Resolve` |
| The environment's AWS credentials alone, for another service | `S3Settings.EnvironmentCredentials` |
| Requests to one bucket | `S3Client` |
| A request to an AWS service signed | `SigV4.Authorization` |
| The region of a bucket | `BucketRegions.FindAsync` |

## Files

| File | What it holds |
|---|---|
| `S3Client.cs` | `S3Client`: objects read, written, listed and deleted; multipart uploads; listings parsed. |
| `S3Settings.cs` | `S3Settings`: key names and aliases, region, endpoint, and which credentials are used. |
| `S3Headers.cs` | `S3Headers`: server-side encryption and requester pays. |
| `SigV4.cs` | `AwsCredential`, `SigV4`. |
| `AwsCredentialSources.cs` | Temporary credentials: the instance metadata service, a container's endpoint, EKS Pod Identity, a web identity through STS. |
| `BucketRegions.cs` | The region of a bucket, asked of S3 and kept for the process. |

## Rules

* **What is signed is what is sent**: path and query go out exactly as encoded for the signature, so the request's URI is
  made without canonicalization.
* **Uploaded data goes unsigned over HTTPS** (`UNSIGNED-PAYLOAD`), where TLS keeps the bytes whole, and hashed over HTTP; the
  key `unsigned_payload` decides otherwise. Bodies that are not data are always signed.
* **Creating needs conditional writes** (`If-None-Match: *`). A store without them is refused with a message: commits to a
  table rest on them.
* **409 means two things.** To a conditional PUT it says that another one is in progress, and the request is sent again; to
  the completion of an upload it is final, and the upload is aborted.
* **A completion can fail with status 200** and an error document: that answer is retried like a failure of the network.
* **A delete says whether the object was there by asking first** (a HEAD): S3 answers the delete of a missing object as a
  success. GCS and Azure answer 404, and need no second request.
* **`start-after` leaves its own key out**, where GCS's and Azure's listings start with it: the client asks for that key
  with a HEAD.
* **A listing that is cut short but names no next page is refused**: the store does not serve ListObjectsV2.
* **Customer-provided encryption keys go with reads and parts too**, other encryption settings only where an object starts.
