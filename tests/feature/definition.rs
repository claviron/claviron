use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use claviron_runtime::AppState;
use claviron_runtime::registry::{self, Component};

use super::{Definition, Feature};

fn instance() -> AppState {
    AppState::standalone_in_fleet("edge", "example", ".")
}

struct Engine;

impl Component<AppState> for Engine {
    type Deps = ();

    fn name(&self) -> &'static str {
        "Engine"
    }
}

trait Ticks: Send + Sync {}

impl Ticks for Engine {}

struct Clock;

struct Timekeeping;

impl Feature for Timekeeping {
    fn define(definition: &mut Definition<'_>) -> registry::Result<()> {
        definition
            .component(Arc::new(Engine))?
            .value(Arc::new(Clock))?
            .capability::<dyn Ticks, Engine>(|engine| engine)?;
        Ok(())
    }
}

#[test]
fn a_feature_adds_a_component_a_value_and_a_capability() {
    let state = instance();
    Definition::new(&state).unwrap().feature::<Timekeeping>().unwrap();

    let registry = state.registry_ref();
    assert!(registry.resolve::<Engine>().is_some());
    assert!(registry.resolve::<Clock>().is_some());
    assert!(registry.resolve_dyn::<dyn Ticks>().is_some());
}

static SHARED_DEFINITIONS: AtomicUsize = AtomicUsize::new(0);

struct Shared;

impl Feature for Shared {
    fn define(definition: &mut Definition<'_>) -> registry::Result<()> {
        SHARED_DEFINITIONS.fetch_add(1, Ordering::Relaxed);
        definition.component(Arc::new(Engine))?;
        Ok(())
    }
}

struct First;

impl Feature for First {
    fn define(definition: &mut Definition<'_>) -> registry::Result<()> {
        definition.feature::<Shared>()?;
        Ok(())
    }
}

struct Second;

impl Feature for Second {
    fn define(definition: &mut Definition<'_>) -> registry::Result<()> {
        definition.feature::<Shared>()?;
        Ok(())
    }
}

/// Two features need a third, and a later definition of the same instance
/// names it again: its component is added once, not rejected as a duplicate.
#[test]
fn a_feature_two_others_need_is_defined_once_per_instance() {
    let state = instance();
    Definition::new(&state).unwrap().feature::<(First, Second)>().unwrap();
    Definition::new(&state).unwrap().feature::<Shared>().unwrap();

    assert_eq!(SHARED_DEFINITIONS.load(Ordering::Relaxed), 1);
    assert!(state.registry_ref().resolve::<Engine>().is_some());
}

#[cfg(feature = "edge")]
struct Directive;

#[cfg(feature = "edge")]
impl Feature for Directive {
    fn define(definition: &mut Definition<'_>) -> registry::Result<()> {
        definition.route_directive(|_| Ok(()))?;
        Ok(())
    }
}

/// A feature that needs an Edge does not pass silently on an instance that
/// has none.
#[cfg(feature = "edge")]
#[test]
fn a_route_directive_is_refused_without_an_edge() {
    let state = instance();
    let error = Definition::new(&state)
        .unwrap()
        .feature::<Directive>()
        .err()
        .expect("no Edge is registered on a bare state");
    assert!(error.to_string().contains("needs an Edge"));
}

/// The entry point as the documents write it. Never called: it only has to
/// type-check.
#[cfg(feature = "cli")]
#[allow(dead_code)]
async fn the_documented_entry_point() -> crate::Result<()> {
    crate::Claviron::from_args(crate::package!())?
        .in_fleet("example")
        .with_features::<(First, Second)>()
        .run()
        .await
}
