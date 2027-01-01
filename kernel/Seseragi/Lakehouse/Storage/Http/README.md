# Kaminari.Seseragi.Lakehouse.Storage.Http

The HTTP side the object store clients and their credential sources share: requests sent with retries over pooled
connections, and the XML, JSON and text of the answers. The retries themselves are `HttpSender`'s, in
`Kaminari.Sazanami.Network`.

## Which one to use

| You need | Use |
|---|---|
| A request sent to a store, its answer read whole | `HttpTransport.SendAsync` → `StoreResponse` (dispose it) |
| A request whose answer your code reads (a ranged read) | `HttpTransport.SendAsync<T>` with a `read` function |
| A request to a machine's credential service | `TokenSources.SendToMachineAsync` (in the folder above) |
| A proxy, or certificates unchecked | `HttpOptions.From` (from configuration keys) |
| An XML listing read element by element | `StoreXml.Root`, `NextChild`, `Text`, `Long`, `Time` |
| An error document's code and message | `StoreXml.Error` |
| Fields of a JSON answer | `StoreJson` over Sazanami's `JsonFields` |
| A size or a time written as text | `StoreText` |

## Files

| File | What it holds |
|---|---|
| `HttpTransport.cs` | `StoreResponse`, `HttpTransport`: sending, one pair of clients per set of options for the whole process (stores, credential services). |
| `HttpOptions.cs` | `HttpOptions`: proxy, hosts that bypass it, its CA, certificate checks; the connection handler they describe. |
| `StoreXml.cs` | XML answers read in place by Sazanami's span scanner. |
| `StoreJson.cs` | JSON answers read by field. |
| `StoreText.cs` | Whole numbers and times. |

## Rules

* **A request is built afresh for every attempt**, so that it is dated and signed at its own time.
* **A failure of the network is a `StorageException` without a status**; an error status is returned as an answer, and the
  client decides what it means. `StoreResponse.Retried` tells whether an attempt went before.
* **Readers throw `FormatException`** (or `JsonSyntaxException`) for an answer of another form; the client turns it into a
  `StorageException` that names the request.
* **An answer cut short is refused, never read as a short one**: a listing that loses keys would lose commits of a Delta
  log. So `StoreXml` checks the root element's name and that it ends.
* **No time limit applies to a request**, only to connecting: an upload takes as long as it takes.
