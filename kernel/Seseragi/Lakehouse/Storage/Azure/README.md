# Kaminari.Seseragi.Lakehouse.Storage.Azure

Azure Blob Storage and Data Lake Storage (and their emulator): the client of a container over the blob REST API, SharedKey
signatures, the settings read from configuration keys, and the sources of OAuth tokens.

## Which one to use

| You need | Use |
|---|---|
| A table on Azure | `CloudStorage.TryOpen` (in the folder above), which uses all of this |
| The settings of an account from keys and environment | `AzureSettings.Resolve` |
| Requests to one container | `AzureClient` |
| A SAS token as query pairs | `AzureSettings.SasAuth` |
| How requests are authorized | `AzureAuth` (`SharedKey`, `Sas`, `RenewedSas`, `Bearer`) |

## Files

| File | What it holds |
|---|---|
| `AzureClient.cs` | `AzureClient`: blobs read, written, listed and deleted; block uploads; listings and block lists parsed. |
| `AzureSettings.cs` | `AzureAuth`, `AzureSettings`: key names and aliases, account, endpoint, the emulator, and which credentials are used. |
| `SharedKey.cs` | `SharedKey`: the string an account key signs, and the header. |
| `AzureCredentialSources.cs` | OAuth tokens: a client secret, workload identity, a managed identity, the Azure CLI. |

## Rules

* **A directory is no file.** With a hierarchical namespace directories are blobs too: a listing leaves them out, and a read or
  a HEAD of one says that there is no file.
* **The end of a blob takes two requests**: Azure has no suffix ranges, so its properties come first, then a range of the
  version they told.
* **An upload needs no request to start.** Blocks get random ids, and the blob appears when its block list is committed. After
  a retry, a blob made of exactly our block ids is our own commit.
* **Uncommitted blocks cannot be deleted**: aborting an upload sends nothing, and the service drops them by itself.
* **Another writer's commit discards our blocks**: an invalid block list while the blob exists means that it was created
  first.
* **The account in a location wins over the one in the keys.**
* **Microsoft Fabric is not served**: its endpoints and tokens are a reason not to open the location.
