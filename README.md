# Service registry client

A Go client for [service-registry](https://github.com/ziryth/service-registry).
Go 1.24.2 or newer, standard library only.

```go
import "github.com/ziryth/service-registry-client" // package registry
```

```go
client, err := registry.NewClient("http://127.0.0.1:8080")
if err != nil {
    return err
}
```

`NewClient` takes an HTTP or HTTPS origin and makes no network requests.
Share one client across goroutines. The registry has no application-level
access control; use it on a trusted network.

## Announce an instance

```go
service := registry.Service{
    ID:       "worker-01",
    Type:     "worker",
    Address:  "http://127.0.0.1:9000",
    OpenAPI:  "/openapi.json",
    Metadata: map[string]string{"version": "1.0"},
}

return client.Maintain(ctx, service)
```

`Maintain` blocks. It registers immediately and sends the same complete PUT
every 10 seconds, including after a registry restart. The server defaults to
a 30-second lease and does not advertise its TTL. If you change the server
TTL, leave room for several heartbeats.

Choose a unique ID across all application types. Use an HTTP or HTTPS origin
for `Address` and an absolute path on that origin for `OpenAPI`. The registry
rejects a type change on an active ID, but **another caller can overwrite or
remove a same-type registration**.

`Maintain` encodes the service once. To change it, cancel the call, wait for
it to return, then start a new one. Do not edit the metadata map concurrently
with registration. For a single PUT, use `client.Register(ctx, service)`.
Omitting metadata clears any previous metadata.

Cancellation stops renewal and returns `ctx.Err()`; it does not send a DELETE.
Let the lease expire, or call `client.Deregister(shutdownCtx, service.ID)`
with a fresh context after renewal stops. Only remove an ID you still own.

## Query the registry

```go
workers, err := client.List(ctx, "worker") // "" lists all types
if err != nil {
    return err
}
for _, worker := range workers {
    fmt.Println(worker.ID, worker.Address, worker.OpenAPI)
}

worker, found, err := client.Lookup(ctx, "worker-01")
if err != nil {
    return err
}
if found {
    fmt.Println(worker.Address)
}
```

IDs and types are case-sensitive. Lists are sorted by ID. Lookup of an
absent or expired instance returns `found == false` and no error.

## Keep a local view

Use `Discovery` when you need frequent reads without a network round trip.
Like `Maintain`, `Run` blocks. The caller owns the goroutine and cancellation.

```go
var discovery registry.Discovery
watchCtx, stop := context.WithCancel(ctx)
done := make(chan error, 1)
go func() { done <- discovery.Run(watchCtx, client) }()

// From any goroutine, while Run is active:
if workers, connected := discovery.List("worker"); connected {
    fmt.Println("workers:", len(workers))
}
if worker, found, connected := discovery.Lookup("worker-01"); connected && found {
    fmt.Println(worker.Address)
}

// At shutdown:
stop()
if err := <-done; !errors.Is(err, context.Canceled) {
    return err
}
```

The zero value starts empty and disconnected. Each connection begins with a
complete snapshot. Until one arrives, `connected` is false. During outages,
queries return the last known data with `connected == false`. A new snapshot
replaces the whole view, even when empty. Callers own their returned slices
and metadata maps. Only one `Run` can be active per `Discovery`.

## Read events directly

Use `Subscribe` instead of `Discovery` to handle individual changes yourself.
No separate initial `List` is needed. The registry captures the snapshot and
starts queuing changes atomically.

```go
sub, err := client.Subscribe(ctx)
if err != nil {
    return err
}
defer sub.Close()

services := make(map[string]registry.Service)
for {
    event, err := sub.Next()
    if err != nil {
        return err
    }
    switch event.Type {
    case registry.Snapshot:
        clear(services)
        for _, service := range event.Services {
            services[service.ID] = service
        }
    case registry.ServiceAdded, registry.ServiceUpdated:
        services[event.Service.ID] = event.Service
    case registry.ServiceRemoved, registry.ServiceExpired:
        delete(services, event.Service.ID)
    }
}
```

The stream covers all types. Read it from one goroutine. `Next` ignores
keepalive comments. Any error, including `io.EOF`, ends the subscription.
Reconnect with `Subscribe` for a fresh snapshot; there is no event replay.
Slow readers may be disconnected by the registry.

## Failures and timeouts

Only `Maintain` and `Discovery.Run` retry. Network failures, stream disconnects
and HTTP 5xx responses trigger delays of 1, 2, 4, 8, then 10 seconds until
recovery. Invalid responses and HTTP 4xx errors are terminal. Use `errors.As`
with `*registry.Problem` to inspect HTTP status and problem details.

Set the optional callback before sharing the client. It runs synchronously
before each retry, possibly from several loops concurrently:

```go
client.OnError = func(err error) {
    slog.Warn("registry retry", "error", err)
}
```

Finite requests and stream setup have a 5-second timeout. Streams have no
overall lifetime limit; a pending read times out after 45 seconds without a
line, allowing for the server's 15-second keepalives. Caller deadlines can
shorten these limits. JSON responses and individual SSE frames are bounded
at 32 MiB.

## Verify

```sh
go test -race -shuffle=on ./...
go vet ./...
```
