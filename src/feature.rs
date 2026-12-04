//! Features: what a Claviron instance is made of.
//!
//! A binary names the features its instance has. Each is a type, and its
//! [`Feature::define`] says what the feature adds. PHP, ACME or DNS ship as
//! crates of their own; the crate is how a feature is built and versioned,
//! the type is how an instance gets it. A Cargo feature compiles a part in;
//! a `Feature` puts it on an instance.

use std::any::{Any, TypeId};
use std::collections::HashSet;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use claviron_runtime::AppState;
use claviron_runtime::registry::{self, Component};

/// A feature of a Claviron instance.
///
/// The type carries no state of its own: it is a name a binary can write.
/// A tuple of features is a feature, defined member by member in
/// declaration order.
pub trait Feature: 'static {
    /// Declare what this feature adds to the instance being defined.
    ///
    /// This runs once per instance, before configuration and boot, in every
    /// process role. It adds; it does not start anything, and what depends
    /// on another component's state belongs to that component's lifecycle.
    fn define(definition: &mut Definition<'_>) -> registry::Result<()>;
}

/// The instance a feature is being defined on.
///
/// Three things can be added, the three the registry knows: a
/// [`component`](Self::component) that takes part in the lifecycle, a
/// [`value`](Self::value) that is only resolved, and a
/// [`capability`](Self::capability) that offers something registered through
/// a trait.
pub struct Definition<'a> {
    state: &'a AppState,
    defined: Arc<Defined>,
}

/// The features already defined on one instance. It lives in that instance's
/// registry, so every definition of the instance sees the same set.
struct Defined(Mutex<HashSet<TypeId>>);

impl<'a> Definition<'a> {
    /// Begin defining on `state`.
    ///
    /// A binary does not call this: [`Claviron`](crate::Claviron) does. It is
    /// for a host that assembles an instance itself, as a runner does.
    pub fn new(state: &'a AppState) -> registry::Result<Self> {
        let registry = state.registry_ref();
        let defined = match registry.resolve::<Defined>() {
            Some(defined) => defined,
            None => {
                let defined = Arc::new(Defined(Mutex::new(HashSet::new())));
                registry.insert(Arc::clone(&defined))?;
                defined
            }
        };
        Ok(Self { state, defined })
    }

    /// Make `F` part of this instance, once.
    ///
    /// A feature that needs another names it here. Naming a feature that is
    /// already defined does nothing, so two features may both need a third,
    /// and the order in which a binary lists them does not matter.
    pub fn feature<F: Feature>(&mut self) -> registry::Result<&mut Self> {
        let first = self
            .defined
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(TypeId::of::<F>());
        if first {
            F::define(self)?;
        }
        Ok(self)
    }

    /// Add a component: it is resolved by its type and takes part in the
    /// ordered lifecycle. A second component of the same type is an error.
    pub fn component<P>(
        &mut self,
        component: Arc<P>,
    ) -> registry::Result<&mut Self>
    where
        P: Component<AppState>,
    {
        self.state.registry_ref().register(component)?;
        Ok(self)
    }

    /// Add a value: it is resolved by its type and has no lifecycle. A second
    /// value of the same type is an error.
    pub fn value<T>(
        &mut self,
        value: Arc<T>,
    ) -> registry::Result<&mut Self>
    where
        T: Any + Send + Sync,
    {
        self.state.registry_ref().insert(value)?;
        Ok(self)
    }

    /// Offer `P`, a component or value this definition has already added, as
    /// the capability `I`, which others resolve by trait.
    ///
    /// `cast` is the unsizing coercion, usually `|it| it`. It is an error if
    /// `P` has not been added. A second capability for the same trait
    /// replaces the first.
    pub fn capability<I, P>(
        &mut self,
        cast: impl FnOnce(Arc<P>) -> Arc<I>,
    ) -> registry::Result<&mut Self>
    where
        I: ?Sized + Send + Sync + 'static,
        P: Any + Send + Sync,
    {
        self.state.registry_ref().bind_dyn::<I, P>(cast)?;
        Ok(self)
    }

    /// Add a component that contributes routes to the hosts it selects.
    ///
    /// It is a component like any other, and the Edge also consults it while
    /// it builds each host. An instance without an Edge cannot take one.
    #[cfg(feature = "edge")]
    pub fn routable<R>(
        &mut self,
        routable: Arc<R>,
    ) -> registry::Result<&mut Self>
    where
        R: claviron_edge::Routable + Component<AppState> + 'static,
    {
        claviron_edge::register_routable(self.state, routable)?;
        Ok(self)
    }

    /// Add a route directive: a name a site's routes may use (`php:`, `lua:`)
    /// and what prepares the routes that use it.
    ///
    /// `install` is the package's own installer for a site registry, the
    /// same one a host that compiles a site by itself would call. The
    /// directive goes on the Edge's sites, so an instance without an Edge
    /// refuses it at boot instead of leaving the directive out.
    #[cfg(feature = "edge")]
    pub fn route_directive(
        &mut self,
        install: fn(&claviron_pipeline::SiteRegistry) -> registry::Result<()>,
    ) -> registry::Result<&mut Self> {
        let hosts = self
            .state
            .registry_ref()
            .resolve::<claviron_edge::HostAppRegistry>()
            .ok_or_else(|| {
                registry::Error::msg(
                    "a route directive needs an Edge, and this instance has none",
                )
            })?;
        install(hosts.site())?;
        Ok(self)
    }

    /// Add an application runtime: what brings one kind of application up
    /// (`php`, `python`) and answers the application manager for it. A second
    /// runtime of the same name is an error.
    #[cfg(feature = "application")]
    pub fn application_runtime(
        &mut self,
        controller: Arc<dyn claviron_app::ApplicationController>,
    ) -> registry::Result<&mut Self> {
        let manager = self
            .state
            .registry_ref()
            .resolve::<claviron_app::ApplicationManager>()
            .ok_or_else(|| {
                registry::Error::msg(
                    "an application runtime needs the application manager, and this instance has none",
                )
            })?;
        manager
            .add(controller)
            .map_err(|error| registry::Error::msg(error.to_string()))?;
        Ok(self)
    }

    /// Whether this process serves: a worker, or a process running
    /// standalone. A master supervises its workers and serves nothing, so a
    /// feature leaves out of it what only a serving process holds.
    ///
    /// A definition runs once in each process, and this is the process's own
    /// role, fixed for its life; it is not a look at what else was defined.
    pub fn serves(&self) -> bool {
        !self.state.is_master()
    }

    /// The directory this instance reads its configuration from.
    pub fn config_dir(&self) -> &Path {
        self.state.config_dir()
    }

    /// The whole state, for what a definition cannot declare yet.
    ///
    /// Every call is something still missing from this type. A definition
    /// that reads the registry here, to branch on whether another feature is
    /// present, depends on the order two features were listed in; name that
    /// feature with [`feature`](Self::feature) instead.
    pub fn undeclared(&self) -> &'a AppState {
        self.state
    }
}

macro_rules! feature_tuple {
    ($($member:ident),+) => {
        impl<$($member: Feature),+> Feature for ($($member,)+) {
            fn define(definition: &mut Definition<'_>) -> registry::Result<()> {
                $(definition.feature::<$member>()?;)+
                Ok(())
            }
        }
    };
}

feature_tuple!(A);
feature_tuple!(A, B);
feature_tuple!(A, B, C);
feature_tuple!(A, B, C, D);
feature_tuple!(A, B, C, D, E);
feature_tuple!(A, B, C, D, E, F);
feature_tuple!(A, B, C, D, E, F, G);
feature_tuple!(A, B, C, D, E, F, G, H);
feature_tuple!(A, B, C, D, E, F, G, H, I);
feature_tuple!(A, B, C, D, E, F, G, H, I, J);
feature_tuple!(A, B, C, D, E, F, G, H, I, J, K);
feature_tuple!(A, B, C, D, E, F, G, H, I, J, K, L);

#[cfg(test)]
#[path = "../tests/feature/definition.rs"]
mod tests;
