use schemreg::CompatibilityLevel as Level;

use super::*;

#[test]
fn every_compatibility_level_keeps_its_name_through_the_trip_to_the_registry() {
    for level in [
        Level::Backward,
        Level::BackwardTransitive,
        Level::Forward,
        Level::ForwardTransitive,
        Level::Full,
        Level::FullTransitive,
        Level::None,
    ] {
        let ours = SchemaCompatibility::try_from(level).unwrap();

        assert_eq!(Level::from(ours), level);
        assert_eq!(format!("{ours:?}"), format!("{level:?}"));
    }
}
