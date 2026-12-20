//! 同一个 REST 客户端的下单、撤单和后台对账共享交易额度。
use super::recovery::{Retryable, retry_after};
use reqwest::{Method, header::HeaderMap};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const CANCEL_RESERVE: u64 = 20;
const CANCEL_RESERVE_PER_SECOND: u64 = 5;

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
    policy: Option<(u64, Duration)>,
    estimated: bool,
    // t 只有整数秒，较晚到期的回报可能已属于下一个窗口。
    overlap: Option<(Instant, u64)>,
}

impl Window {
    // 已知策略的窗口重置后，第一批响应到达前也要累计扣减并发请求。
    fn roll(&mut self, now: Instant) {
        if self.reset.is_none_or(|t| t > now) {
            return;
        }
        if let Some((until, left)) = self.overlap.take().filter(|&(until, _)| until > now) {
            self.reset = Some(until);
            self.remaining = left;
            self.estimated = false;
        } else if let Some((quota, width)) = self.policy {
            self.remaining = quota;
            self.reset = now.checked_add(width);
            self.estimated = true;
        }
    }

    fn spend(&mut self, cost: u64) {
        self.remaining = self.remaining.saturating_sub(cost);
        if let Some((_, left)) = &mut self.overlap {
            *left = left.saturating_sub(cost);
        }
    }

    fn wait(&self, now: Instant, reserve: u64) -> Option<Duration> {
        let primary = self.reset.filter(|_| self.remaining <= reserve);
        let overlap = self.overlap.filter(|&(_, n)| n <= reserve).map(|(t, _)| t);
        primary.max(overlap).filter(|&t| t > now).map(|t| t - now)
    }

    fn update(&mut self, now: Instant, remaining: u64, seconds: u64, rejected: bool) {
        let until = now
            .checked_add(Duration::from_secs(seconds.max(1)))
            .unwrap_or(now + Duration::from_secs(1));
        self.roll(now);
        // 同窗口的响应可能乱序，旧响应不能把已消耗的额度加回来。
        if let Some(reset) = self.reset.filter(|&reset| reset > now) {
            if self.estimated {
                self.reset = Some(until);
                self.estimated = false;
            } else if rejected && remaining == 0 {
                // 迟到的 429 可能缺少重置头，不能用兜底时间提前打开已耗尽的窗口。
                self.reset = Some(if self.remaining == 0 {
                    reset.max(until)
                } else {
                    until
                });
            } else if until > reset {
                // 旧计时器到期前，两份余量都要扣减本地新请求。
                let (end, left) = self.overlap.get_or_insert((until, remaining));
                *end = (*end).max(until);
                *left = (*left).min(remaining);
            }
            self.remaining = self.remaining.min(remaining);
        } else {
            self.reset = Some(until);
            self.remaining = remaining;
            self.estimated = false;
        }
    }
}

#[derive(Default)]
struct Windows {
    trading: Window,
    writes: Window,
    other: Window,
    retry_submit: Option<Instant>,
}

impl Windows {
    fn wait(&self, route: Route, now: Instant) -> Option<Duration> {
        self.wait_for(route, now, 1)
    }

    fn wait_for(&self, route: Route, now: Instant, cost: u64) -> Option<Duration> {
        if route == Route::Other {
            return self.other.wait(now, 0);
        }
        let reserve = if route == Route::Cancel {
            0
        } else {
            CANCEL_RESERVE
        };
        let extra = cost - 1;
        let wait = self.trading.wait(now, reserve + extra);
        let keep = if route == Route::Cancel {
            0
        } else {
            CANCEL_RESERVE_PER_SECOND
        };
        // 只撤单窗口同时暂停交易类查询。恢复后查询仍只消耗分钟额度。
        let mut wait = wait.max(self.writes.wait(now, keep + extra));
        if route == Route::Submit {
            wait = wait.max(
                self.retry_submit
                    .and_then(|t| t.checked_duration_since(now))
                    .filter(|d| !d.is_zero()),
            );
        }
        wait
    }

    fn take(&mut self, route: Route, now: Instant) -> anyhow::Result<()> {
        self.take_units(route, now, 1)
    }

    fn take_units(&mut self, route: Route, now: Instant, cost: u64) -> anyhow::Result<()> {
        anyhow::ensure!(
            (1..=15).contains(&cost) && (cost == 1 || route == Route::Submit),
            "invalid Predict request cost"
        );
        self.writes.roll(now);
        self.trading.roll(now);
        self.other.roll(now);
        if let Some(wait) = self.wait_for(route, now, cost) {
            return Err(limited(wait));
        }
        // 只在发送时扣减已知余量，避免并发请求同时用掉第 21 次。
        let minute = if route == Route::Other {
            &mut self.other
        } else {
            &mut self.trading
        };
        minute.spend(cost);
        if route.write() {
            self.writes.spend(cost);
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
            if let (Some(q), Some(w @ (1 | 60))) = (policy.and_then(|p| number(p, "q")), width) {
                bucket.policy = Some((q, Duration::from_secs(w)));
            }
            bucket.update(now, left, reset, rejected);
            parsed = true;
            exhausted |= left == 0;
        }
        let value = |key: &str| headers.get(key)?.to_str().ok()?.trim().parse::<u64>().ok();
        // 批量请求可能因整批放不下而 429，两个窗口仍有余量。只暂停新单，保留实际撤单额度。
        if parsed && rejected && !exhausted && route == Route::Submit {
            let delay = retry_after(headers)
                .or_else(|| value("ratelimit-reset").map(Duration::from_secs))
                .unwrap_or_default()
                .max(Duration::from_secs(1));
            self.retry_submit = self.retry_submit.max(now.checked_add(delay));
        } else if !parsed || (rejected && !exhausted) {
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
    pub(super) fn submit_capacity(&self) -> usize {
        let mut windows = self.0.lock().unwrap();
        let now = Instant::now();
        windows.writes.roll(now);
        windows.trading.roll(now);
        (1..=15)
            .rev()
            .find(|n| windows.wait_for(Route::Submit, now, *n).is_none())
            .unwrap_or(0) as usize
    }

    pub(super) fn take_submits(&self, n: usize) -> anyhow::Result<()> {
        self.0
            .lock()
            .unwrap()
            .take_units(Route::Submit, Instant::now(), n as u64)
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
    fn twenty_is_cancel_only_even_with_late_replies_and_multiple_clients() {
        let limits = Limits::default();
        let clone = limits.clone();
        limits
            .observe(Submit, &headers(r#""rps";r=8;t=1, "rpm";r=21;t=30"#), false)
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
    fn weighted_submit_leaves_five_writes_and_twenty_minute_tokens() {
        let now = Instant::now();
        let mut w = Windows::default();
        let mut h = headers(r#""rps";r=10;t=1, "rpm";r=30;t=20"#);
        h.insert(
            "ratelimit-policy",
            r#""rps";q=40;w=1, "rpm";q=500;w=60"#.parse().unwrap(),
        );
        w.observe(Submit, &h, false, now).unwrap();
        assert!(w.take_units(Submit, now, 6).is_err());
        w.take_units(Submit, now, 5).unwrap();
        assert!(w.take(Submit, now).is_err());
        for _ in 0..5 {
            w.take(Cancel, now).unwrap();
        }
        assert!(w.take(Cancel, now).is_err());
        let next = now + Duration::from_secs(1);
        assert!(w.take(Submit, next).is_err());
        w.take(Cancel, next).unwrap();
        let reset = now + Duration::from_secs(21);
        for n in [15, 15, 5] {
            w.take_units(Submit, reset, n).unwrap();
        }
        assert!(w.take(Submit, reset).is_err());
        w.take(Cancel, reset).unwrap();
    }

    #[test]
    fn older_reset_cannot_erase_newer_limits_or_local_batch_costs() {
        let mut w = Windows::default();
        let base = Instant::now();
        let at = |ms| base + Duration::from_millis(ms);
        let mut h = headers(r#""rps";r=39;t=1, "rpm";r=439;t=50"#);
        h.insert(
            "ratelimit-policy",
            r#""rps";q=40;w=1, "rpm";q=500;w=60"#.parse().unwrap(),
        );
        w.observe(Submit, &h, false, at(800)).unwrap();
        for n in [15, 15, 4] {
            w.take_units(Submit, at(1600), n).unwrap();
        }
        w.observe(
            Submit,
            &headers(r#""rps";r=6;t=1, "rpm";r=405;t=49"#),
            false,
            at(1720),
        )
        .unwrap();
        w.take(Cancel, at(1750)).unwrap();
        w.observe(Submit, &headers(r#""rps";r=35;t=1"#), false, at(1760))
            .unwrap();
        assert!(w.wait(Submit, at(1820)).is_some());
        assert!(w.take_units(Submit, at(1820), 5).is_err());
        assert!(w.take(TradingRead, at(1820)).is_err());
        for _ in 0..5 {
            w.take(Cancel, at(1820)).unwrap();
        }
        assert!(w.take(Cancel, at(1820)).is_err());
        w.take_units(Submit, at(2800), 5).unwrap();
    }

    #[test]
    fn minute_reserve_survives_an_earlier_reset_without_policy() {
        let mut w = Windows::default();
        let base = Instant::now();
        let at = |ms| base + Duration::from_millis(ms);
        w.observe(Submit, &headers(r#""rpm";r=30;t=1"#), false, at(0))
            .unwrap();
        w.observe(Submit, &headers(r#""rpm";r=22;t=60"#), false, at(800))
            .unwrap();
        w.take_units(Submit, at(900), 2).unwrap();
        assert!(w.take(Submit, at(1050)).is_err());
        w.take(Cancel, at(1050)).unwrap();
        w.take(Submit, at(60800)).unwrap();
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
    fn zero_second_budget_pauses_trading_reads_without_erasing_minute_budget() {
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
        assert!(w.take(TradingRead, now).is_err());
        w.take(TradingRead, now + Duration::from_secs(1)).unwrap();
        w.take(Submit, now + Duration::from_secs(1)).unwrap();
    }

    #[test]
    fn rejected_batch_with_nonzero_budget_keeps_cancellation_available() {
        let now = Instant::now();
        let mut w = Windows::default();
        let mut h = headers(r#""rps";r=7;t=1, "rpm";r=47;t=15"#);
        h.insert("retry-after", "2".parse().unwrap());
        assert!(w.observe(Submit, &h, true, now).is_err());
        assert!(w.take(Submit, now).is_err());
        for _ in 0..2 {
            w.take(Cancel, now).unwrap();
        }
        assert!(w.take(TradingRead, now).is_err());
        for _ in 0..5 {
            w.take(Cancel, now).unwrap();
        }
        assert!(w.take(Cancel, now).is_err());
        assert!(w.take(Submit, now + Duration::from_secs(1)).is_err());
        w.take(Submit, now + Duration::from_secs(2)).unwrap();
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
