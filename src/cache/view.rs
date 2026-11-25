#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadView {
    pub generation: u64,
    pub feed_watermark: u64,
}
