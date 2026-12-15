pub fn symbol(instrument: &str) -> String {
    instrument.trim_end_matches(".BINANCE").to_ascii_lowercase()
}
