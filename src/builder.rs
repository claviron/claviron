//! The definition of a Claviron instance, as a binary's `main` writes it.
//!
//! [`Claviron`] is a builder: it names the binary, takes the options every
//! binary shares and the features this one has, and then checks or serves.
//! Nothing of it remains once the instance runs.

use std::path::PathBuf;
use std::sync::Arc;

use claviron_runtime::env::LOCAL;
use claviron_runtime::registry;
use claviron_runtime::{AppState, ApplicationBuild, FleetName, ServerName};

use crate::server::{Server, ServerOptions};
use crate::{Definition, Feature};

/// The binary's own Cargo package. Write it with [`package!`](crate::package).
#[derive(Clone, Copy, Debug)]
pub struct Package {
    pub name: &'static str,
    pub version: &'static str,
}

/// The package this is written in: its name and version.
///
/// A macro, because only code expanded in the binary reads the binary's own
/// Cargo metadata; a function here would read Claviron's.
#[macro_export]
macro_rules! package {
    () => {
        $crate::Package {
            name: ::core::env!("CARGO_PKG_NAME"),
            version: ::core::env!("CARGO_PKG_VERSION"),
        }
    };
}

/// The options every Claviron binary takes.
///
/// [`Claviron::from_args`] reads them from the command line. A binary with a
/// command line of its own can flatten these options into its parser.
#[derive(Clone, Debug)]
#[cfg_attr(feature = "cli", derive(clap::Args))]
pub struct Options {
    /// The directory configuration is read from. Relative to the working
    /// directory.
    #[cfg_attr(
        feature = "cli",
        arg(short = 'c', long, value_name = "DIR", default_value = "config")
    )]
    pub config_dir: PathBuf,
    /// The instance's name. The launcher can supply a default.
    #[cfg_attr(feature = "cli", arg(short = 'n', long, value_name = "NAME", value_parser = str::parse::<ServerName>))]
    pub name: Option<ServerName>,
    /// The Orbit fleet to join. Without one it is the binary's own
    /// ([`Claviron::in_fleet`]), or Claviron's default.
    #[cfg_attr(feature = "cli", arg(short = 'f', long, value_name = "NAME", value_parser = str::parse::<FleetName>))]
    pub fleet: Option<FleetName>,
    /// Worker processes; zero runs standalone.
    #[cfg(feature = "supervisor")]
    #[cfg_attr(
        feature = "cli",
        arg(
            long,
            visible_alias = "worker-count",
            value_name = "COUNT",
            default_value_t
        )
    )]
    pub workers: u8,
    /// Select `.env.<environment>` after `.env`, defaulting to `local`.
    #[cfg_attr(feature = "cli", arg(long, value_name = "NAME", default_value = LOCAL))]
    pub environment: String,
    /// Check the configuration and run nothing.
    #[cfg_attr(feature = "cli", arg(short = 't', long))]
    pub check_config: bool,
    /// Version supplied by the application for management clients.
    #[cfg_attr(feature = "cli", arg(skip))]
    pub application_version: Option<&'static str>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            config_dir: PathBuf::from("config"),
            name: None,
            fleet: None,
            #[cfg(feature = "supervisor")]
            workers: 0,
            environment: LOCAL.to_owned(),
            check_config: false,
            application_version: None,
        }
    }
}

#[cfg(feature = "cli")]
impl Options {
    /// Read the options from the process's command line. `--help`,
    /// `--version` and a malformed line end the process, as they do for any
    /// command.
    fn from_args(package: Package) -> Self {
        use clap::{Args, Command, FromArgMatches};

        let command = Command::new(package.name).version(package.version);
        let mut matches = Self::augment_args(command).get_matches();
        Self::from_arg_matches_mut(&mut matches)
            .unwrap_or_else(|error| error.exit())
    }
}

/// A role: a feature a binary starts from rather than adds.
///
/// `lumenize::Edge` is one. A binary that is a Lumenize Edge says so in its
/// first word, and names what it adds of its own after it:
///
/// ```ignore
/// lumenize::Edge::from_args(claviron::package!())?
///     .with_features::<RustRoutes>()
///     .serve()
///     .await
/// ```
///
/// The role selects the features its instance starts with.
pub trait Role: Sized {
    type Features: Feature;

    /// Define an instance in this role with the given options.
    fn configure(
        options: Options
    ) -> Claviron<impl FnOnce(&AppState) -> registry::Result<()>> {
        Claviron::configure(options).with_features::<Self::Features>()
    }

    /// Define an instance of this package in this role, with the options on
    /// the command line.
    #[cfg(feature = "cli")]
    fn from_args(
        package: Package
    ) -> crate::Result<Claviron<impl FnOnce(&AppState) -> registry::Result<()>>>
    {
        Ok(Claviron::from_args(package)?.with_features::<Self::Features>())
    }
}

/// A Claviron instance being defined.
///
#[cfg_attr(feature = "cli", doc = "```no_run")]
#[cfg_attr(not(feature = "cli"), doc = "```ignore")]
/// # use claviron::{Claviron, Definition, Feature, registry};
/// # struct Routes;
/// # impl Feature for Routes {
/// #     fn define(_: &mut Definition<'_>) -> registry::Result<()> { Ok(()) }
/// # }
/// # struct Php;
/// # impl Feature for Php {
/// #     fn define(_: &mut Definition<'_>) -> registry::Result<()> { Ok(()) }
/// # }
/// # async fn main_() -> claviron::Result<()> {
/// Claviron::from_args(claviron::package!())?
///     .with_features::<(Routes, Php)>()
///     .run()
///     .await
/// # }
/// ```
pub struct Claviron<R = fn(&AppState) -> registry::Result<()>> {
    server: Server<R>,
    options: Options,
    fleet: Option<FleetName>,
}

impl Claviron {
    /// Define an instance with the given options.
    pub fn configure(options: Options) -> Self {
        Self { server: Server::new(), options, fleet: None }
    }

    /// Define an instance of this package with the options on the command
    /// line.
    #[cfg(feature = "cli")]
    pub fn from_args(
        package: Package
    ) -> crate::Result<Claviron<impl FnOnce(&AppState) -> registry::Result<()>>>
    {
        let mut options = Options::from_args(package);
        options.application_version = Some(package.version);
        if options.name.is_none() {
            options.name =
                Some(package.name.parse::<ServerName>().map_err(|error| {
                    crate::Error::Other(format!(
                        "package name {:?} cannot name the instance: {error}; give it a name",
                        package.name
                    ))
                })?);
        }
        Ok(Self::configure(options))
    }
}

impl<R> Claviron<R>
where
    R: FnOnce(&AppState) -> registry::Result<()>,
{
    /// The fleet this binary joins unless its options name another.
    pub fn in_fleet(
        mut self,
        fleet: impl Into<FleetName>,
    ) -> Self {
        self.fleet = Some(fleet.into());
        self
    }

    /// Give the instance its features: one type, or a tuple of them.
    ///
    /// Each is defined once, in declaration order and in each process role.
    /// Only types are taken: what a binary adds of its own is a feature it
    /// names. See [`Feature`].
    pub fn with_features<F>(
        self
    ) -> Claviron<impl FnOnce(&AppState) -> registry::Result<()>>
    where
        F: Feature,
    {
        Claviron {
            server: self.server.register(|state: &AppState| {
                Definition::new(state)?.feature::<F>()?;
                Ok(())
            }),
            options: self.options,
            fleet: self.fleet,
        }
    }

    /// Alias for [`serve`](Self::serve).
    pub async fn run(self) -> crate::Result<()> {
        self.serve().await
    }

    /// Read the configuration the way [`serve`](Self::serve) would and report
    /// whether it holds. Nothing runs: no listener, no worker, no background
    /// work.
    pub async fn check(self) -> crate::Result<()> {
        self.into_server().check_config().await
    }

    /// Boot the instance and serve until it is asked to stop. If the options
    /// select a configuration check, validate and return before serving.
    pub async fn serve(self) -> crate::Result<()> {
        if self.options.check_config {
            self.check().await
        } else {
            self.into_server().serve().await
        }
    }

    fn into_server(self) -> Server<R> {
        let Self { server, options, fleet } = self;
        let mut server_options = ServerOptions::new()
            .config_dir(options.config_dir)
            .environment(options.environment);
        if let Some(name) = options.name {
            server_options = server_options.name(name);
        }
        if let Some(fleet) = options.fleet.or(fleet) {
            server_options = server_options.fleet_name(fleet);
        }
        #[cfg(feature = "supervisor")]
        {
            server_options = server_options.workers(options.workers);
        }
        let server = if let Some(version) = options.application_version {
            server.with_definitions(move |state| {
                state
                    .registry_ref()
                    .insert(Arc::new(ApplicationBuild { version }))
                    .map(|_| ())
            })
        } else {
            server
        };
        server.options(server_options)
    }
}
