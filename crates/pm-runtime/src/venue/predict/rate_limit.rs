//! 同一个 REST 客户端的下单、撤单和后台对账共享交易额度。
use super::recovery::{Retryable, retry_after};
use reqwest::{Method, header::HeaderMap};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const CANCEL_RESERVE: u64 = 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Route {
    Submit,
    Cancel,
    TradingRead,
    Other,
}

impl Route {
    pub(super) fn new(method: &Method, path: &str) -> Self {
        if path == "/orders/remove" {
            Self::Cancel
        } else if path == "/orders" || path.starts_with("/orders/") {
            if method == Method::POST {
                Self::Submit
            } else {
                Self::TradingRead
            }
        } else if path.starts_with("/markets/")
            && (path.ends_with("/orderbook")
                || path.ends_with("/quote")
                || path == "/markets/quotes")
        {
            Self::TradingRead
        } else {
            Self::Other
        }
    }

    fn write(self) -> bool {
        matches!(self, Self::Submit | Self::Cancel)
    }
}

#[derive(Debug)]
pub(super) struct RateLimited;

impl std::fmt::Display for RateLimited {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Predict rate limit window active")
    }
}

fn limited(wait: Duration) -> anyhow::Error {
    anyhow::Error::new(Retryable {
        retry_after: Some(wait),
    })
    .context(RateLimited)
}

#[derive(Default)]
struct Window {
    remaining: u64,
    reset: Option<Instant>,
    capacity: Option<u64>,
}

impl Window {
    // 只用当前分钟按时间折算的富余量，额度未知或已过期时等 WS。
    fn spare_read(&self, now: Instant) -> bool {
        let (Some(reset), Some(capacity)) = (self.reset, self.capacity) else {
            return false;
        };
        let left = reset.saturating_duration_since(now);
        !left.is_zero()
            && left <= Duration::from_secs(60)
            && capacity > CANCEL_RESERVE
            && self.remaining.saturating_sub(CANCEL_RESERVE + 1) as u128 * 60_000
                >= (capacity - CANCEL_RESERVE) as u128 * left.as_millis().max(1)
    }

    fn wait(&self, now: Instant, reserve: u64) -> Option<Duration> {
        self.reset
            .filter(|&until| until > now && self.remaining <= reserve)
            .map(|until| until - now)
    }

    fn update(&mut self, now: Instant, remaining: u64, seconds: u64, rejected: bool) {
        let until = now
            .checked_add(Duration::from_secs(seconds.max(1)))
            .unwrap_or(now + Duration::from_secs(1));
        // 同窗口的响应可能乱序，旧响应不能把已消耗的额度加回来。
        if let Some(reset) = self.reset.filter(|&reset| reset > now) {
            if rejected && remaining == 0 {
                // 迟到的 429 可能缺少重置头，不能用兜底时间提前打开已耗尽的窗口。
                self.reset = Some(if self.remaining == 0 {
                    reset.max(until)
                } else {
                    until
                });
            }
            self.remaining = self.remaining.min(remaining);
        } else {
            self.reset = Some(until);
            self.remaining = remaining;
        }
    }
}

#[derive(Default)]
struct Windows {
    trading: Window,
    writes: Window,
    other: Window,
}

impl Windows {
    fn wait(&self, route: Route, now: Instant) -> Option<Duration> {
        if route == Route::Other {
            return self.other.wait(now, 0);
        }
        let reserve = if route == Route::Cancel {
            0
        } else {
            CANCEL_RESERVE
        };
        let wait = self.trading.wait(now, reserve);
        if route.write() {
            wait.max(self.writes.wait(now, 0))
        } else {
            wait
        }
    }

    fn take(&mut self, route: Route, now: Instant) -> anyhow::Result<()> {
        if let Some(wait) = self.wait(route, now) {
            return Err(limited(wait));
        }
        // 只在发送时扣减已知余量，避免并发请求同时用掉第 21 次。
        let minute = if route == Route::Other {
            &mut self.other
        } else {
            &mut self.trading
        };
        minute.remaining = minute.remaining.saturating_sub(1);
        if route.write() {
            self.writes.remaining = self.writes.remaining.saturating_sub(1);
        }
        Ok(())
    }

    fn observe(
        &mut self,
        route: Route,
        headers: &HeaderMap,
        rejected: bool,
        now: Instant,
    ) -> anyhow::Result<()> {
        let minute = if route == Route::Other {
            &mut self.other
        } else {
            &mut self.trading
        };
        let mut parsed = false;
        let mut exhausted = false;
        // RateLimit 列出所有窗口，简写头只代表最接近耗尽的一个窗口。
        for (name, fields) in entries(headers, "ratelimit") {
            let (Some(left), Some(reset)) = (number(fields, "r"), number(fields, "t")) else {
                continue;
            };
            let policy = entries(headers, "ratelimit-policy")
                .find(|(key, _)| *key == name)
                .map(|(_, fields)| fields);
            let width = policy.and_then(|fields| number(fields, "w"));
            let bucket = match (name, width) {
                ("rps", _) | (_, Some(1)) if route.write() => &mut self.writes,
                ("rpm", _) | (_, Some(60)) => &mut *minute,
                _ => continue,
            };
            bucket.update(now, left, reset, rejected);
            bucket.capacity = policy.and_then(|fields| number(fields, "q"));
            parsed = true;
            exhausted |= left == 0;
        }
        if !parsed || (rejected && !exhausted) {
            let value = |key: &str| headers.get(key)?.to_str().ok()?.trim().parse::<u64>().ok();
            let limit = value("ratelimit-limit");
            let per_second = route.write()
                && entries(headers, "ratelimit-policy").any(|(_, fields)| {
                    number(fields, "w") == Some(1)
                        && number(fields, "q") == limit
                        && limit.is_some()
                });
            let bucket = if per_second { &mut self.writes } else { minute };
            let reset =
                value("ratelimit-reset").or_else(|| retry_after(headers).map(|v| v.as_secs()));
            if rejected {
                bucket.update(now, 0, reset.unwrap_or(1), true);
            } else if let (Some(left), Some(reset)) = (value("ratelimit-remaining"), reset) {
                bucket.update(now, left, reset, false);
                bucket.capacity = limit;
            }
        }
        if rejected {
            let wait = self.wait(route, now).unwrap_or(Duration::from_secs(1));
            tracing::warn!(target: "predict_execution", ?route, retry_after_ms = wait.as_millis() as u64, "Predict HTTP 429");
            return Err(limited(wait));
        }
        Ok(())
    }
}

fn entries<'a>(
    headers: &'a HeaderMap,
    key: &'static str,
) -> impl Iterator<Item = (&'a str, &'a str)> {
    headers
        .get_all(key)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .filter_map(|entry| entry.split_once(';'))
        .map(|(name, fields)| (name.trim().trim_matches('"'), fields))
}

fn number(fields: &str, name: &str) -> Option<u64> {
    fields
        .split(';')
        .filter_map(|field| field.split_once('='))
        .find(|(key, _)| key.trim() == name)?
        .1
        .trim()
        .parse()
        .ok()
}

#[derive(Clone, Default)]
pub(super) struct Limits(Arc<Mutex<Windows>>);

impl Limits {
    pub(super) fn spare_trading_read(&self) -> bool {
        self.0.lock().unwrap().trading.spare_read(Instant::now())
    }

    pub(super) fn allows(&self, route: Route) -> bool {
        self.0.lock().unwrap().wait(route, Instant::now()).is_none()
    }
    pub(super) fn take(&self, route: Route) -> anyhow::Result<()> {
        self.0.lock().unwrap().take(route, Instant::now())
    }
    pub(super) fn observe(
        &self,
        route: Route,
        headers: &HeaderMap,
        rejected: bool,
    ) -> anyhow::Result<()> {
        self.0
            .lock()
            .unwrap()
            .observe(route, headers, rejected, Instant::now())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Route::*;

    fn headers(value: &'static str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert("ratelimit", value.parse().unwrap());
        h
    }

    #[test]
    fn optional_reads_only_use_surplus_in_a_known_minute() {
        let now = Instant::now();
        let mut windows = Windows::default();
        let mut h = headers(r#""rpm";r=261;t=30"#);
        windows.observe(Cancel, &h, false, now).unwrap();
        assert!(!windows.trading.spare_read(now));
        h.insert("ratelimit-policy", r#""rpm";q=500;w=60"#.parse().unwrap());
        windows.observe(Cancel, &h, false, now).unwrap();
        assert!(windows.trading.spare_read(now));
        windows.take(TradingRead, now).unwrap();
        assert!(!windows.trading.spare_read(now));
        assert!(windows.wait(Submit, now).is_none());
        assert!(windows.trading.spare_read(now + Duration::from_secs(1)));
        assert!(!windows.trading.spare_read(now + Duration::from_secs(30)));
    }

    #[test]
    fn twenty_is_cancel_only_even_with_late_replies_and_multiple_clients() {
        let limits = Limits::default();
        let clone = limits.clone();
        limits
            .observe(Submit, &headers(r#""rps";r=3;t=1, "rpm";r=21;t=30"#), false)
            .unwrap();
        assert!(clone.allows(Submit));
        assert!(clone.allows(TradingRead));
        clone.take(Submit).unwrap();
        limits
            .observe(TradingRead, &headers(r#""rpm";r=25;t=30"#), false)
            .unwrap();
        assert!(!limits.allows(Submit));
        for path in [
            "/orders",
            "/orders/matches",
            "/orders/hash",
            "/markets/1/orderbook",
        ] {
            assert!(clone.take(Route::new(&Method::GET, path)).is_err());
        }
        limits.take(Cancel).unwrap();
        assert!(clone.allows(Cancel));
        assert!(clone.allows(Other));
    }

    #[test]
    fn second_and_minute_expire_independently() {
        let now = Instant::now();
        let mut w = Windows::default();
        let mut h = headers(r#""burst";r=0;t=1, "trading";r=20;t=32"#);
        h.insert(
            "ratelimit-policy",
            r#""burst";q=40;w=1, "trading";q=500;w=60"#.parse().unwrap(),
        );
        h.insert("ratelimit-remaining", "0".parse().unwrap());
        h.insert("ratelimit-reset", "1".parse().unwrap());
        assert!(
            w.observe(Submit, &h, true, now)
                .unwrap_err()
                .is::<RateLimited>()
        );
        assert!(w.take(Cancel, now).is_err());
        let next = now + Duration::from_secs(1);
        w.take(Cancel, next).unwrap();
        assert!(w.take(Submit, next).is_err());
        assert!(w.take(TradingRead, next).is_err());
        w.take(Submit, now + Duration::from_secs(32)).unwrap();
    }

    #[test]
    fn zero_second_budget_does_not_block_reads_or_erase_minute_budget() {
        let now = Instant::now();
        let mut w = Windows::default();
        w.observe(
            Submit,
            &headers(r#""rps";r=0;t=1, "rpm";r=400;t=33"#),
            false,
            now,
        )
        .unwrap();
        assert!(w.take(Submit, now).is_err());
        assert!(w.take(Cancel, now).is_err());
        w.take(TradingRead, now).unwrap();
        w.take(Submit, now + Duration::from_secs(1)).unwrap();
    }

    #[test]
    fn simple_headers_keep_cancel_capacity_and_429_respects_reset() {
        let now = Instant::now();
        let mut w = Windows::default();
        let mut h = HeaderMap::new();
        h.insert("ratelimit-remaining", "20".parse().unwrap());
        h.insert("ratelimit-reset", "12".parse().unwrap());
        w.observe(Other, &h, false, now).unwrap();
        w.take(Submit, now).unwrap();
        w.observe(TradingRead, &h, false, now).unwrap();
        assert!(w.take(Submit, now).is_err());
        w.take(Cancel, now).unwrap();
        h.insert("ratelimit-reset", "13".parse().unwrap());
        h.insert("retry-after", "1".parse().unwrap());
        let err = w.observe(Cancel, &h, true, now).unwrap_err();
        assert_eq!(
            err.downcast_ref::<Retryable>().unwrap().retry_after,
            Some(Duration::from_secs(13))
        );
        w.observe(
            Submit,
            &HeaderMap::new(),
            true,
            now + Duration::from_secs(1),
        )
        .unwrap_err();
        assert!(w.take(Cancel, now + Duration::from_secs(12)).is_err());
        w.take(Submit, now + Duration::from_secs(13)).unwrap();
    }
}
