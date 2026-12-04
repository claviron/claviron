<p align="center">
  <img src="assets/logo.svg" width="280" alt="Claviron logo">
</p>

# Claviron

**Move to Rust at your own pace**

Claviron is an application-first toolkit for building and running services.
Run Rust alongside your existing applications. Keep them together as a modular
monolith or distribute them across independent processes.

Build your own Edge and serve public traffic directly. Terminate TLS, route
requests, serve files, and dispatch to your applications at the Edge. Your
application controls every layer, from listeners and access rules to handlers
and response policies. Enable what you need. An omitted layer adds no work
per request.

## Fleet awareness

**Taste the power of Orbit.** Drop the sockets between sibling applications
on the same host. **No dial. The connection starts with the runtime.**
As each application boots, it joins its Orbit fleet. Peers exchange requests
and events directly through shared memory. Orbit uses futexes, umtx, and shared address waits.

[Fleet awareness](docs/design/FLEETAWARE.md) · [Orbit Link](docs/design/ORBIT_LINK.md)

The same Axum app served **2.57× as many responses per second** through
Orbit Link as through Caddy's HTTP/1.1 reverse proxy, using **63% less CPU
per response** across the frontend and app. All three paths passed the
same 128-connection HTTP/1.1 load phase with zero errors.

| Path to Axum | Responses/s | Combined CPU/response |
| --- | ---: | ---: |
| Caddy → HTTP/1.1 upstream | 60,058 | 296.23 µs |
| Claviron Edge → HTTP/1.1 upstream | 118,736 | 128.17 µs |
| Claviron Edge → Orbit Link | 154,190 | 108.30 µs |

[Axum proxy benchmark and methodology](docs/bench/http1-proxy-axum.md)

## One listener, many protocols

**Route by ALPN, before the first request.** A TLS client names the protocol it
wants in its ClientHello, and Claviron selects the handshake from that. An ACME
TLS-ALPN-01 challenge is answered on the same port 443 as your sites. A
protocol of your own gets its own handshake, client certificates and
execution on a host you already serve, with no second host or listener. It
inherits the host's quota, ACL and access log, as you declare.

ALPN selects terms, never trust: a client chooses what it offers, so a protocol
id decides which handshake a connection gets, not whom the server believes.

[ALPN routing](docs/design/ALPN_ROUTING.md) · [Session profiles](crates/edge/README.md#alpn-session-profiles)

## Move to Rust without a full rewrite

Keep your application behind Claviron and add a **Rust intercept** for the first
route you want to move. Claviron runs the Rust handler first. Requests it leaves
unhandled continue to the existing application. You can move one API, a hot path,
or a security check at a time while keeping the public URL and host policies.

Start with a route that benefits from Rust's type and memory safety, or one
where you want to reduce latency or CPU use. Claviron can run the new Rust code
alongside your PHP, Python, JavaScript, Go, Java, or C/C++ application. Each part
can keep its existing runtime and move on its own schedule.

## Design contracts

- [Role composition](docs/design/ROLE_COMPOSITION.md) · [Feature definition](docs/design/FEATURE_DEFINITION.md) · [Hot pipeline](docs/design/HOT_PIPELINE.md) · [Edge backends](docs/design/EDGE_BACKENDS.md) · [ALPN routing](docs/design/ALPN_ROUTING.md)
- [Early data](docs/design/EARLY_DATA_POLICY.md) · [Connection hijack](docs/design/CONNECTION_HIJACK.md) · [Lifetime policy](docs/design/LIFETIME_POLICY.md)
- [Graceful ownership](docs/design/GRACEFUL_OWNERSHIP.md) · [Hot client pool](docs/design/HOT_CLIENT_POOL.md) · [Worker adoption](docs/design/WORKER_ADOPTION.md) · [Incarnation masking](docs/design/INCARNATION_MASKING.md)
- [Fleet awareness](docs/design/FLEETAWARE.md) · [Orbit Link](docs/design/ORBIT_LINK.md) · [Link Invoke](docs/design/LINK_INVOKE.md)
- [Production environment](docs/design/PRODUCTION_ENVIRONMENT.md) · [All design contracts](docs/design/README.md)

## Build your own Edge

Start with the [Edge example](https://github.com/claviron/examples/tree/main/edge-server)
or the [Edge configuration guide](crates/edge/README.md).

Your binary says what its instance has by naming features. DNS, ACME
certificate automation and gRPC administration are three of them, each from
its own crate. Use compatible releases of the three, enable their server
features, and enable `cli` on `claviron` for the command line every Claviron
binary shares.

```rust
use claviron::Claviron;
use claviron_acme::Acme;
use claviron_dns::Dns;
use claviron_grpc::Grpc;

#[tokio::main]
async fn main() -> claviron::Result<()> {
    Claviron::from_args(claviron::package!())?
        .with_features::<(Dns, Acme, Grpc)>()
        .run()
        .await
}
```

What you write yourself is a feature too: a type in your binary that says what
it adds. See [Feature definition](docs/design/FEATURE_DEFINITION.md).

[ACME](https://github.com/claviron/acme) · [gRPC administration](https://github.com/claviron/grpc) · [DNS](https://github.com/claviron/dns) · [Runnable examples](https://github.com/claviron/examples)

## Bring your application

- **Rust** — Serve an Axum or Warp application with [Claviron Runner](https://github.com/claviron/runner), or add [reusable backends and layers](docs/design/EDGE_BACKENDS.md) to your Edge.
- **PHP** — [Embed PHP or use FastCGI](https://github.com/claviron/php). Run Laravel with [Lumenize](https://github.com/claviron/lumenize) or Symfony with [Skene](https://github.com/claviron/skene).
- **Python** — Run FastAPI and other ASGI applications with [Gufi](https://github.com/claviron/gufi).
- **JavaScript, Go, Java, and C/C++** — Use the native bindings to connect an application to Claviron over [Orbit Link](docs/design/ORBIT_LINK.md). [Browse runnable examples](https://github.com/claviron/examples).

## Put boundaries where they belong

**TLS first.** Require mutual TLS on the virtual host that needs it.
On a TLS listener, the Edge verifies client certificates during the
handshake, before any request reaches your application.

```yaml
admin.example.test:
  transport:
    non_ssl: reject
  tls:
    client_auth:
      ca_bundle: certs/client-ca.pem
```

[Register a route extension](crates/edge/README.md#route-extensions)

Let your Edge apply CORS and verify CSRF before a request reaches embeded scripts.

```yaml
routes:
  /account:
    csrf: true
```


**Watch configuration with Congif.** Enable `config-watch` for native file
notifications on watched sources. A change to a single setting can trigger
reload. Claviron validates and prepares the candidate before atomically
publishing the new snapshot. Invalid edits leave the active snapshot in place.

[Congif](https://crates.io/crates/congif) · [Binding and reload](docs/design/HOT_PIPELINE.md#binding-and-reload)

## Serve static files at the Edge

Mount asset directories, serve directory indexes, and configure `try_files`
or an SPA fallback. Large files stream from disk with backpressure. Small
files can be cached in memory and shared across workers when the fleet cache
is enabled.

| Capability | HTTP specification |
| --- | --- |
| ETag and Last-Modified, conditional requests, and single byte ranges | [RFC 9110 §§8.8, 13–14](https://www.rfc-editor.org/rfc/rfc9110.html#section-8.8) |
| Browser freshness via Cache-Control and Expires, with opt-in immutable assets | [RFC 9111 §5](https://www.rfc-editor.org/rfc/rfc9111.html#section-5), [RFC 8246](https://www.rfc-editor.org/rfc/rfc8246.html) |
| Negotiated Brotli and Zstandard representations | [RFC 9110 §12.5](https://www.rfc-editor.org/rfc/rfc9110.html#section-12.5), [RFC 7932](https://www.rfc-editor.org/rfc/rfc7932.html), [RFC 8878](https://www.rfc-editor.org/rfc/rfc8878.html) |

[Static file configuration and caching](crates/files/README.md)

## Performance

**Plain HTTP.** At the highest load all three configurations passed in the
same Linux HTTP/1.1 run, Claviron with Axum delivered 3.27× Caddy's throughput
with 68% less server CPU per response.

| Server | Responses/s | CPU/response |
| --- | ---: | ---: |
| Caddy 2.11.9 | 268,817 | 74.76 µs |
| Claviron + Axum, 32 workers | 879,753 | 24.09 µs |

A separate run reached **1,045,500 responses/s** with Claviron and Warp.
[Matched Caddy comparison](docs/bench/http1-plain-caddy.md) · [Warp peak](docs/bench/http1-plain-128.md)

<img src="assets/pentaglot.svg" width="24" height="24" alt=""> <strong>Pentaglot.</strong>
Embedded libphp served **227k JSON responses/s** and the C module served
**306k responses/s** in the same benchmark suite. The PHP route uses a
persistent application with OPcache warmed at startup and runs without
Composer or a framework. [Pentaglot results and setup](https://github.com/claviron/examples/blob/021e63143fead9423289f7945ce8a24e99fb8663/pentaglot/README.md#benchmark)

**Persistent PHP.** With 128 PHP instances and 1,024 connections, both servers
completed the five-minute runs without errors. Each cell shows responses per
second and server CPU per response.

| Workload | Claviron | FrankenPHP 1.13.5 |
| --- | ---: | ---: |
| Plain PHP | 299,896 / 64.72 µs | 90,015 / 227.23 µs |
| Symfony, with Skene on Claviron | 88,139 / 312.43 µs | 41,398 / 565.52 µs |

[FrankenPHP comparison](docs/bench/php-frankenphp.md) · [Laravel/Lumenize results](https://github.com/claviron/examples/blob/main/BENCHMARKS.md)

## Near-native throughput with managed workers

On Linux with 1,024 HTTP/1.1 connections, Claviron Other delivered **93% of
native Hyper's throughput** at the highest load both passed. Its 40 supervised
worker processes kept meeting the SLA up to 38,912 outstanding requests.

| Server | Responses/s at 16,384 outstanding | Server CPU/response | Last passing outstanding target |
| --- | ---: | ---: | ---: |
| Native Hyper, 40 runtime threads | 1,811,355 | 14.50 µs | 16,384 |
| Claviron Other, 40 worker processes | 1,678,101 | 16.31 µs | 38,912 |

[HTTP/1.1 benchmark and methodology](docs/bench/http1-plain-1024.md)

With [Claviron for Apple](https://github.com/claviron/apple), see embedded and
linked applications together and add workers from the same app.

<p>
  <img src="assets/gui-applications.png" width="740" alt="Claviron for Apple showing running embedded and linked applications">
</p>
<p>
  <img src="assets/gui-workers.png" width="740" alt="Add Worker confirmation with eight running workers in Claviron for Apple">
</p>

[Crates.io](https://crates.io/crates/claviron) · [API documentation](https://docs.rs/claviron) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

[Examples](https://github.com/claviron/examples) · [Bench HTTP](https://github.com/claviron/bench-http) · [Break](https://github.com/iadev09/break)

Licensed under [MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE).
