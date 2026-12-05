/// The business-day interpretation captured when a read view opens. A view
/// keeps this interpretation for its whole lifetime, so reads that started
/// before a midnight crossing or a calendar update still resolve
/// `business_day(...)` and `current_business_day` the way they did at the
/// start of the read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CapturedDayContext {
    pub timezone_minutes: i32,
    pub calendar_version: u64,
    pub now_epoch_seconds: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadView {
    pub generation: u64,
    pub feed_watermark: u64,
    /// Session day context captured at view open; `None` when the session had
    /// no timezone configured.
    pub day: Option<CapturedDayContext>,
}
