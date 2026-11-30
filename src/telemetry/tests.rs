use super::{LogLevel, filter};

#[test]
fn a_log_level_filters_klens_and_leaves_its_dependencies_at_warn_and_rmcp_at_error() {
    for (level, expected) in [
        (LogLevel::Off, "off"),
        (LogLevel::Error, "error"),
        (LogLevel::Warn, "rmcp=error,warn"),
        (LogLevel::Info, "klens=info,rmcp=error,warn"),
        (LogLevel::Debug, "klens=debug,rmcp=error,warn"),
        (LogLevel::Trace, "klens=trace,rmcp=error,warn"),
    ] {
        assert_eq!(filter(level, "klens").unwrap().to_string(), expected);
    }
}
