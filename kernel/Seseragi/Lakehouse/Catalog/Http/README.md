# Kaminari.Seseragi.Lakehouse.Catalog.Http

The HTTP and JSON that the catalog clients share. The retries themselves are `HttpSender`'s, in `Kaminari.Sazanami.Network`.

## Which one to use

| You need | Use |
|---|---|
| A JSON request sent to a catalog | `CatalogTransport.SendAsync` → `HttpAnswer` (dispose it) |
| A fixed bearer token | `BearerAuth` |
| Another way to authorize requests | implement `ICatalogAuth` |
| The service's own error model in messages | an `ErrorExplainer`, given to `CatalogTransport` |
| The fields of an answer | `CatalogJson.Root`, `Fields`, then `Str`, `Required`, `Long`, `Millis`, `Strings`, `Map` |
| An error answer's code and message as a message tells them | `CatalogJson.RootOrNone`, `ErrorText` |
| One page of a list, with the next page's token | `CatalogJson.Page` |
| A request's body | `CatalogJson.Write` (dispose it after the request) |

## Files

| File | What it holds |
|---|---|
| `CatalogTransport.cs` | `CatalogTransport`, `ICatalogAuth`, `BearerAuth`, `ErrorExplainer`. |
| `CatalogJson.cs` | `CatalogJson`, `JsonItemReader`. |

## Rules

* **Only what is safe is retried**: GET, HEAD, and requests marked `idempotent`. Others are sent once, as a second attempt could
  do their work twice.
* **Authorization has two steps.** `PrepareAsync` fetches what is needed in the mode of the request; `Authorize` then only adds it,
  afresh for every attempt. After a 401, `Refused` drops what is held and says whether to send the request once more.
* **URLs are sent as written.** Callers escape each part themselves: canonicalization would undo escapes that carry meaning.
* **Answers are read leniently.** A field of another kind reads as missing, as services add and retype fields; only the answer
  itself must be a JSON object.
* **A client given by the caller stays the caller's**; without one, all catalogs share one.
