# Coffee Shop Protocol

Plain TCP, UTF-8 text. Every message is one line ending in `\n` (a trailing `\r` is ignored).
A line may be at most **1024 bytes including the `\n`**.

Commands are case-insensitive, product names are lowercase. Fields are separated by spaces.

## Products

| Product   | Preparation time |
|-----------|------------------|
| coffee    | 4 s              |
| tea       | 3 s              |
| croissant | 2 s              |

Initial stock is a random number from 10 to 50 for each product (or the saved stock from `server/stock.json`).

## Client → Server

| Command | Reply | Notes |
|---|---|---|
| `ROLE CLIENT` | – (`ERROR` on failure) | Default role if `ROLE` is never sent. |
| `ROLE PROVIDER` | – (`ERROR provider already connected`) | Only one provider at a time. Pending alerts are sent right after. |
| `MENU` | `MENU coffee=N tea=N croissant=N` | Current stock. |
| `ORDER <product> <qty> [<product> <qty> ...]` | `ACCEPTED <id> <seconds>` / `REFUSED <product> <left>` / `ERROR <reason>` | All items are checked and taken atomically. Repeated products are summed. |
| `DELIVER <product> <qty> [...]` | `DELIVERED` / `ERROR only provider can deliver` | Provider only. Adds to stock. |
| `QUIT` | – | The server closes the connection. |

`<qty>` must be a positive integer written with digits only.
Order time in seconds = sum of `qty × preparation time`.

## Server → Client (asynchronous)

| Message | When |
|---|---|
| `READY <id>` | Order `<id>` finished preparing. |
| `ALERT <product> <qty>` | Sent to the provider when a product drops below 5. If no provider is connected the alert is kept and sent when a provider connects (if the product is still low). |

If a client disconnects, its orders are cancelled, nothing is sent and the products go back to stock.

## Errors

Every bad input gets `ERROR <reason>` and the connection stays open:

- unknown command, missing or extra parameters;
- quantity that is not a positive integer, unknown product;
- line longer than 1024 bytes (the rest of the line is discarded up to the next `\n`);
- line that is not valid UTF-8;
- empty line.

## Example

```
C: MENU
S: MENU coffee=21 tea=13 croissant=7
C: ORDER coffee 2 croissant 1
S: ACCEPTED 1 10
C: ORDER tea 50
S: REFUSED tea 13
C: ORDER pizza 1
S: ERROR unknown product pizza
S: READY 1
```

Provider:

```
C: ROLE PROVIDER
S: ALERT croissant 3
C: DELIVER croissant 20 tea 5
S: DELIVERED
```
