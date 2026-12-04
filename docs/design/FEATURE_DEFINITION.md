# Feature definition

Design identifier: `FEATURE_DEFINITION`.

[ROLE_COMPOSITION](ROLE_COMPOSITION.md) says a role is derived from the parts a
binary selects. This note says how a binary writes that selection down, and
what a part is allowed to do while it is being added.

It is about the parts of a server. It is not an application framework: nothing
here says how application code is written.

## Vocabulary

| Word | Meaning |
| --- | --- |
| `Claviron` | The definition of an instance: a builder. Nothing of it remains once the instance runs. |
| Instance | A running Claviron process family, with a name and a fleet. |
| Feature | A part of an instance that a binary selects by naming a type. |
| Component | A participant in the ordered lifecycle. |
| Value | Something resolved by type, with no lifecycle. |
| Capability | Something already added, offered through a trait. |
| Application | A workload the instance hosts (`claviron::app`). Not the binary, and not a host's handler. |

"Provider" is not in this list. The word names a relation, that something
supplies something, and so it fits every type that gives anything. It is not a
contract and not a naming convention. `Provide<T>` stays: it is the verb at the
place of use.

A Cargo feature and a `Feature` are one thing at two lifetimes. The Cargo
feature compiles a part in; the type puts it on an instance at boot
([LIFETIME_POLICY](LIFETIME_POLICY.md)). In writing, Cargo's is lowercase in
backticks (`sqlite`) and the type is capitalized (`Php`).

## The entry point

Space in `main.rs` is expensive. Only what is specific to this binary belongs
there; whatever is the same in every binary does not.

```rust
#[tokio::main]
async fn main() -> claviron::Result<()> {
    Claviron::from_args(claviron::package!())?
        .with_features::<(RustRoutes, Php)>()
        .run()
        .await
}
```

- `package!()` is the binary's own Cargo package. It is a macro because only
  code expanded in the binary reads the binary's metadata. It names the
  instance by default and records the build.
- `from_args` reads the options every binary takes: the configuration
  directory, the instance and fleet names, workers, the environment, and
  whether to check or serve. It needs the `cli` Cargo feature. A binary with a
  command line of its own fills `Options` and calls `Claviron::configure`.
- `with_features` takes types only: one, or a tuple. What a binary adds of its
  own is a feature it names, in a file named for what it is. There is no
  registration callback and no file that lists registrations.
- `run` checks or serves as the options say. `check` and `serve` are the
  explicit forms. The choice is made before the instance exists, because a
  check must not open the files a running service owns.

The top type is `Claviron` and not `Server`: the binary is not called claviron,
its features carry their own names, and this is the one place the reader meets
the word. An instance need not listen for HTTP at all.

## A feature

```rust
pub struct Php;

impl Feature for Php {
    fn define(php: &mut Definition<'_>) -> registry::Result<()> { ... }
}
```

The type is used as a name: `define` takes no value of it. It may be a unit
struct, or the type that serves the feature when the crate already has one
with the right name (`impl Feature for Domains`). It lives at the root of its
crate, in `lib.rs`, so the first thing a reader of the crate sees is what it
adds. A feature inside a crate lives in that module's `mod.rs`. A tuple of
features is a feature.

## A role

Some features are not added to an instance; the instance starts from them.
That is a role ([ROLE_COMPOSITION](ROLE_COMPOSITION.md)), and a binary says it
in its first word:

```rust
lumenize::Edge::from_args(claviron::package!())?
    .with_features::<RustRoutes>()
    .run()
    .await
```

A role is a feature that names the features it stands on: `lumenize::Edge` is
Laravel on an Edge and brings the PHP engines itself. Declaring one takes no
code, `impl Role for Edge {}`, and gives the type `configure` and `from_args`,
which return the same `Claviron` builder. Because it is still a feature,
another feature may name it, and it is defined once.

Whether a feature comes from a crate or is written in the binary makes no
difference to the contract.

## What a definition may add

| Method | Adds | Needs |
| --- | --- | --- |
| `component` | A participant in the lifecycle | |
| `value` | A value resolved by type | |
| `capability` | A trait others resolve, over something already added | |
| `feature` | Another feature, once per instance | |
| `routable` | A component that contributes routes to the hosts it selects | `edge` |
| `route_directive` | A name a site's routes may use (`php:`, `lua:`) and what prepares them | `edge` |
| `application_runtime` | What brings one kind of application up and answers the application manager for it | `application` |

The first three are the registry's own. The others are Claviron's kinds; each
is a method that exists only when its Cargo feature is compiled in, so a
feature that needs an Edge does not compile without one.

A WebTransport session handler needs no method of its own: a routable binds
it on the hosts it selects.

A definition runs once in each process. `serves()` says whether this one
serves, a worker or a standalone process, so a feature can leave out of a
master what only a serving process holds. That is the process's own role, not
a look at what else was defined.

Kinds not yet given a method, in the order they are expected: a task, the
owner of a configuration document, fleet resources, a session profile selected
by ALPN, a handshake-only profile.

## Rules

1. **A definition writes and does not read.** It does not branch on whether
   another feature is present. A feature that needs another names it with
   `feature`, which defines it once however many ask and in whatever order the
   binary listed them. What depends on another component's state belongs to a
   component's own dependencies and boot.
2. **`undeclared()` is the way out, and it is counted.** It hands the whole
   state to what a definition cannot declare yet. Every use is something still
   missing from `Definition`; the number of uses is the work that remains.
3. **Only types are selected.** No closure, no free function.
4. **What is missing fails at compile time or at boot, never on a request.**
   A kind whose Cargo feature is off is a method that does not exist. A
   feature another one needs is named, so it is there. A component a feature
   depends on is a dependency its boot requires. None of these becomes an
   `Option` that a request path has to test: the public API is simple because
   the checks were paid for earlier, not because they were hidden.

## What this replaces

Nothing is removed by this note. `Server`, `ServerOptions`,
`Server::register`, `Server::with_services`, the free `register` functions of
the packages and `application_build::register!` keep working. They are the
earlier way of writing the same thing and will be deprecated as each package
gains its feature type.
