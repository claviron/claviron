//! The definition of a Claviron instance, as a binary's `main` writes it.
//!
//! [`Claviron`] is a builder: it names the binary, takes the options every
//! binary shares and the features this one has, and then checks or serves.
//! Nothing of it remains once the instance runs.

use std::path::PathBuf;
use std::sync::Arc;

use claviron_runtime::registry;
use claviron_runtime::{AppState, ApplicationBuild, FleetName, ServerName};

use crate::server::{Server, ServerOptions};
use crate::{Definition, Error, Feature};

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
/// command line of its own fills them itself.
#[derive(Clone, Debug)]
pub struct Options {
    /// The directory configuration is read from. Relative to the working
    /// directory.
    pub config_dir: PathBuf,
    /// The instance's name. Without one it is the package's name.
    pub name: Option<ServerName>,
    /// The Orbit fleet to join. Without one it is the binary's own
    /// ([`Claviron::in_fleet`]), or Claviron's default.
    pub fleet: Option<FleetName>,
    /// Worker processes; zero runs standalone.
    #[cfg(feature = "supervisor")]
    pub workers: u8,
    /// Select `.env.<environment>` after `.env`. Never `production`.
    pub environment: Option<String>,
    /// Run in production. Only ever chosen explicitly.
    pub production: bool,
    /// Check the configuration and run nothing.
    pub check_config: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            config_dir: PathBuf::from("config"),
            name: None,
            fleet: None,
            #[cfg(feature = "supervisor")]
            workers: 0,
            environment: None,
            production: false,
            check_config: false,
        }
    }
}

#[cfg(feature = "cli")]
impl Options {
    /// Read the options from the process's command line. `--help`,
    /// `--version` and a malformed line end the process, as they do for any
    /// command.
    fn from_args(package: Package) -> Self {
        use clap::{Arg, ArgAction, Command, value_parser};

        let command = Command::new(package.name)
            .version(package.version)
            .arg(
                Arg::new("config-dir")
                    .long("config-dir")
                    .value_name("DIR")
                    .default_value("config")
                    .value_parser(value_parser!(PathBuf))
                    .help("Directory configuration is read from"),
            )
            .arg(
                Arg::new("name")
                    .long("name")
                    .value_name("NAME")
                    .value_parser(str::parse::<ServerName>)
                    .help("Instance name [default: the package name]"),
            )
            .arg(
                Arg::new("fleet")
                    .long("fleet")
                    .value_name("NAME")
                    .value_parser(str::parse::<FleetName>)
                    .help("Orbit fleet to join"),
            )
            .arg(
                Arg::new("environment")
                    .long("environment")
                    .value_name("NAME")
                    .conflicts_with("production")
                    .help("Select .env.NAME after .env"),
            )
            .arg(
                Arg::new("production")
                    .long("production")
                    .action(ArgAction::SetTrue)
                    .help("Run in production"),
            )
            .arg(
                Arg::new("check-config")
                    .long("check-config")
                    .action(ArgAction::SetTrue)
                    .help("Check the configuration and run nothing"),
            );
        #[cfg(feature = "supervisor")]
        let command = command.arg(
            Arg::new("workers")
                .long("workers")
                .value_name("COUNT")
                .default_value("0")
                .value_parser(value_parser!(u8))
                .help("Worker processes; zero runs standalone"),
        );

        let mut matches = command.get_matches();
        Self {
            config_dir: matches
                .remove_one("config-dir")
                .expect("config-dir has a default"),
            name: matches.remove_one("name"),
            fleet: matches.remove_one("fleet"),
            #[cfg(feature = "supervisor")]
            workers: matches
                .remove_one("workers")
                .expect("workers has a default"),
            environment: matches.remove_one("environment"),
            production: matches.get_flag("production"),
            check_config: matches.get_flag("check-config"),
        }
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
///     .run()
///     .await
/// ```
///
/// Implementing it takes no code: `impl Role for Edge {}`. The role is still
/// a [`Feature`], so another feature may name it and it is defined once.
pub trait Role: Feature + Sized {
    /// Define an instance of this package in this role, with the given
    /// options.
    fn configure(
        package: Package,
        options: Options,
    ) -> Claviron<impl FnOnce(&AppState) -> registry::Result<()>> {
        Claviron::configure(package, options).with_features::<Self>()
    }

    /// Define an instance of this package in this role, with the options on
    /// the command line.
    #[cfg(feature = "cli")]
    fn from_args(
        package: Package
    ) -> crate::Result<Claviron<impl FnOnce(&AppState) -> registry::Result<()>>>
    {
        Ok(Claviron::from_args(package)?.with_features::<Self>())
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
    package: Package,
    fleet: Option<FleetName>,
}

impl Claviron {
    /// Define an instance of this package with the given options.
    pub fn configure(
        package: Package,
        options: Options,
    ) -> Claviron<impl FnOnce(&AppState) -> registry::Result<()>> {
        // The build is the binary's own, so it is there before any feature.
        let version = package.version;
        let server = Server::new().register(move |state: &AppState| {
            state
                .registry_ref()
                .insert(Arc::new(ApplicationBuild { version }))
                .map(|_| ())
        });
        Claviron { server, options, package, fleet: None }
    }

    /// Define an instance of this package with the options on the command
    /// line.
    #[cfg(feature = "cli")]
    pub fn from_args(
        package: Package
    ) -> crate::Result<Claviron<impl FnOnce(&AppState) -> registry::Result<()>>>
    {
        Ok(Self::configure(package, Options::from_args(package)))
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
            package: self.package,
            fleet: self.fleet,
        }
    }

    /// Check or serve, as the options say.
    pub async fn run(self) -> crate::Result<()> {
        if self.options.check_config {
            self.check().await
        } else {
            self.serve().await
        }
    }

    /// Read the configuration the way [`serve`](Self::serve) would and report
    /// whether it holds. Nothing runs: no listener, no worker, no background
    /// work.
    pub async fn check(self) -> crate::Result<()> {
        self.into_server()?.check_config().await
    }

    /// Boot the instance and serve until it is asked to stop.
    pub async fn serve(self) -> crate::Result<()> {
        self.into_server()?.serve().await
    }

    fn into_server(self) -> crate::Result<Server<R>> {
        let Self { server, options, package, fleet } = self;
        let name = match options.name {
            Some(name) => name,
            None => package.name.parse::<ServerName>().map_err(|error| {
                Error::Other(format!(
                    "package name {:?} cannot name the instance: {error}; give it a name",
                    package.name
                ))
            })?,
        };
        let mut server_options =
            ServerOptions::new().config_dir(options.config_dir).name(name);
        if let Some(fleet) = options.fleet.or(fleet) {
            server_options = server_options.fleet_name(fleet);
        }
        #[cfg(feature = "supervisor")]
        {
            server_options = server_options.workers(options.workers);
        }
        server_options = match (options.production, options.environment) {
            (true, _) => server_options.production(),
            (false, Some(environment)) => {
                server_options.environment(environment)
            }
            (false, None) => server_options,
        };
        Ok(server.options(server_options))
    }
}
