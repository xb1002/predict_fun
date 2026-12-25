//! 同一个 REST 客户端的下单、撤单和后台对账共享交易额度。
use super::recovery::{Retryable, retry_after};
use reqwest::{Method, header::HeaderMap};
use std::{
    cmp::Ordering,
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

#[derive(Clone, Copy)]
struct ResponseTime {
    received: Instant,
    date: Option<i64>,
    minute_ttl: Option<i64>,
}

impl ResponseTime {
    fn new(headers: &HeaderMap, received: Instant) -> Self {
        let date = headers
            .get(reqwest::header::DATE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| chrono::DateTime::parse_from_rfc2822(v).ok())
            .map(|date| date.timestamp());
        let minute_ttl = entries(headers, "ratelimit")
            .find(|(name, _)| *name == "rpm")
            .and_then(|(_, fields)| number(fields, "t"))
            .filter(|n| (1..=60).contains(n))
            .map(|n| n as i64);
        Self {
            received,
            date,
            minute_ttl,
        }
    }

    fn compare(self, old: Self, second: bool) -> Option<Ordering> {
        if let (Some(a), Some(b)) = (self.date, old.date) {
            let width = if second { 1 } else { 60 };
            return Some(a.div_euclid(width).cmp(&b.div_euclid(width)));
        }
        // 缺少 Date 时，分钟倒计时给出秒在分钟内的位置。按单调时间就近还原跨分或迟到的回执。
        let delta = old.minute_ttl? - self.minute_ttl?;
        let elapsed = self
            .received
            .saturating_duration_since(old.received)
            .as_secs() as i64;
        let minutes = (elapsed - delta + 30).div_euclid(60);
        let advance = minutes * 60 + delta;
        // 倒计时异常跳变时，不能据此提前补充额度。
        (advance <= elapsed + 1).then(|| if second { advance } else { minutes }.cmp(&0))
    }
}

#[derive(Default)]
struct Window {
    remaining: u64,
    reset: Option<Instant>,
    policy: Option<(u64, Duration)>,
    estimated: bool,
    last: Option<ResponseTime>,
    spent: u64,
    retry_until: Option<Instant>,
    // 时间信息不足的回执独立到期，不能把旧余额延长到新回执的截止时刻。
    uncertain: Vec<(Instant, u64)>,
}

impl Window {
    // 已知策略的窗口重置后，第一批响应到达前也要累计扣减并发请求。
    fn roll(&mut self, now: Instant) {
        if self.reset.is_none_or(|t| t > now) {
            return;
        }
        if let Some((quota, width)) = self.policy {
            self.remaining = quota;
            self.reset = now.checked_add(width);
            self.estimated = true;
            self.spent = 0;
        }
    }

    fn spend(&mut self, cost: u64) {
        self.remaining = self.remaining.saturating_sub(cost);
        self.spent = self.spent.saturating_add(cost);
        for (_, left) in &mut self.uncertain {
            *left = left.saturating_sub(cost);
        }
    }

    fn wait(&self, now: Instant, reserve: u64) -> Option<Duration> {
        let primary = self.reset.filter(|_| self.remaining <= reserve);
        let overlap = self
            .uncertain
            .iter()
            .filter(|(_, n)| *n <= reserve)
            .map(|(t, _)| *t)
            .max();
        primary
            .max(overlap)
            .max(self.retry_until)
            .filter(|&t| t > now)
            .map(|t| t - now)
    }

    fn update(
        &mut self,
        time: ResponseTime,
        second: bool,
        policy: Option<(u64, Duration)>,
        remaining: u64,
        seconds: u64,
        retry: Option<Duration>,
    ) {
        let now = time.received;
        let order = self.last.and_then(|last| time.compare(last, second));
        let until = now
            .checked_add(Duration::from_secs(seconds.max(1)))
            .unwrap_or(now + Duration::from_secs(1));
        // 429 的明确等待时间独立于窗口余额，迟到的回执不能倒退窗口或缩短等待。
        if let Some(delay) = retry
            && remaining == 0
        {
            self.retry_until = self
                .retry_until
                .max(Some(until))
                .max(now.checked_add(delay));
        }
        if order == Some(Ordering::Less) {
            return;
        }
        self.policy = policy.or(self.policy);
        self.roll(now);
        self.uncertain.retain(|&(end, _)| end > now);
        self.last = Some(time);
        let spent = std::mem::take(&mut self.spent);
        if order == Some(Ordering::Greater) && !self.estimated {
            // 新窗口已由服务端确认。不能把本地尚未收到回执的一批请求也退回。
            self.remaining = self
                .policy
                .map_or(remaining, |(q, _)| remaining.min(q.saturating_sub(spent)));
            self.reset = Some(until);
            self.uncertain.clear();
            return;
        }
        // 同窗口的响应可能乱序，旧响应不能把已消耗的额度加回来。
        if let Some(reset) = self.reset.filter(|&reset| reset > now) {
            if self.estimated {
                self.reset = Some(until);
                self.estimated = false;
            } else if retry.is_some() && remaining == 0 {
                self.reset = Some(until);
            } else if order == Some(Ordering::Equal) {
                self.reset = Some(reset.max(until));
            } else if until > reset {
                self.uncertain
                    .retain(|&(end, left)| end > until || left < remaining);
                self.uncertain.push((until, remaining));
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
        let time = ResponseTime::new(headers, now);
        let retry = rejected.then(|| retry_after(headers).unwrap_or_default());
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
            let second = route.write() && (name == "rps" || width == Some(1));
            let bucket = if second {
                &mut self.writes
            } else if name == "rpm" || width == Some(60) {
                &mut *minute
            } else {
                continue;
            };
            let policy = policy
                .and_then(|p| number(p, "q"))
                .zip(width.filter(|w| matches!(w, 1 | 60)))
                .map(|(q, w)| (q, Duration::from_secs(w)));
            bucket.update(time, second, policy, left, reset, retry);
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
                bucket.update(time, per_second, None, 0, reset.unwrap_or(1), retry);
            } else if let (Some(left), Some(reset)) = (value("ratelimit-remaining"), reset) {
                bucket.update(time, per_second, None, left, reset, None);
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
    pub(super) fn submit_capacity(&self, maximum: usize) -> usize {
        let mut windows = self.0.lock().unwrap();
        let now = Instant::now();
        windows.writes.roll(now);
        windows.trading.roll(now);
        (1..=maximum)
            .rev()
            .find(|n| windows.wait_for(Route::Submit, now, *n as u64).is_none())
            .unwrap_or(0)
    }

    pub(super) fn take_submits(&self, n: usize) -> anyhow::Result<()> {
        self.0
            .lock()
            .unwrap()
            .take_units(Route::Submit, Instant::now(), n as u64)
    }

    // 保留普通查询池的鉴权和持仓核对机会，探测不使用交易额度。
    pub(super) fn take_probe(&self) -> bool {
        let mut windows = self.0.lock().unwrap();
        let now = Instant::now();
        windows.other.roll(now);
        windows.other.wait(now, 2).is_none() && windows.take(Route::Other, now).is_ok()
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

    #[test]
    fn single_submissions_share_headroom_without_the_batch_size_limit() {
        let limits = Limits::default();
        assert_eq!(limits.submit_capacity(32), 32);
        limits
            .observe(
                Submit,
                &headers(r#""rps";r=26;t=20, "rpm";r=39;t=60"#),
                false,
            )
            .unwrap();
        assert_eq!(limits.submit_capacity(32), 19);
        assert_eq!(limits.submit_capacity(15), 15);
        limits.take(Submit).unwrap();
        assert_eq!(limits.submit_capacity(32), 18);
        limits.take(Cancel).unwrap();
        assert_eq!(limits.submit_capacity(32), 17);
    }

    #[test]
    fn probes_leave_other_budget_for_auth_and_do_not_spend_trading_quota() {
        let limits = Limits::default();
        limits
            .observe(Other, &headers(r#""rpm";r=3;t=60"#), false)
            .unwrap();
        assert!(limits.take_probe());
        assert!(!limits.take_probe());
        limits.take(Other).unwrap();
        limits.take(Other).unwrap();
        assert!(!limits.allows(Other));
        assert!(limits.allows(Submit) && limits.allows(Cancel));
    }

    fn headers(value: &'static str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert("ratelimit", value.parse().unwrap());
        h
    }

    fn budgets(left: u64, minute: u64, seconds: u64) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(
            "ratelimit-policy",
            r#""rps";q=40;w=1, "rpm";q=500;w=60"#.parse().unwrap(),
        );
        h.insert(
            "ratelimit",
            format!(r#""rps";r={left};t=1, "rpm";r={minute};t={seconds}"#)
                .parse()
                .unwrap(),
        );
        h
    }

    #[test]
    fn consecutive_seconds_do_not_chain_old_balances_across_resets() {
        // 5408087，22:30:22 至 24 秒分别消耗 15、18、2 次，第三秒仍可挂单。
        let mut w = Windows::default();
        let base = Instant::now();
        let at = |ms| base + Duration::from_millis(ms);
        w.observe(Submit, &budgets(39, 370, 38), false, at(333))
            .unwrap();
        w.take_units(Submit, at(600), 14).unwrap();
        w.observe(Submit, &budgets(25, 356, 38), false, at(987))
            .unwrap();
        w.take_units(Submit, at(1100), 8).unwrap();
        w.observe(Submit, &budgets(32, 348, 37), false, at(1292))
            .unwrap();
        w.take_units(Submit, at(1600), 10).unwrap();
        w.observe(Submit, &budgets(22, 338, 37), false, at(1842))
            .unwrap();
        w.take(Submit, at(2078)).unwrap();
        w.observe(Submit, &budgets(39, 337, 36), false, at(2152))
            .unwrap();
        w.take(Cancel, at(2152)).unwrap();
        w.observe(Cancel, &budgets(38, 336, 36), false, at(2174))
            .unwrap();
        w.take_units(Submit, at(2174), 3).unwrap();
    }

    #[test]
    fn next_minute_releases_old_reserve_and_ignores_late_headers() {
        let mut w = Windows::default();
        let now = Instant::now();
        let next = now + Duration::from_millis(200);
        w.observe(Submit, &budgets(8, 20, 1), false, now).unwrap();
        assert!(w.take(Submit, now).is_err());
        w.take(Cancel, next).unwrap();
        w.observe(Cancel, &budgets(39, 499, 60), false, next)
            .unwrap();
        w.observe(Submit, &budgets(7, 19, 1), false, next).unwrap();
        w.take_units(Submit, next, 3).unwrap();
    }

    #[test]
    fn dated_reset_preserves_concurrent_batches_and_ignores_old_policy() {
        let mut w = Windows::default();
        let now = Instant::now();
        let next = now + Duration::from_millis(100);
        let mut first = headers(r#""rps";r=39;t=1"#);
        first.insert("date", "Thu, 24 Dec 2026 12:00:00 GMT".parse().unwrap());
        first.insert("ratelimit-policy", r#""rps";q=40;w=1"#.parse().unwrap());
        w.observe(Submit, &first, false, now).unwrap();
        for _ in 0..2 {
            w.take_units(Submit, now, 15).unwrap();
        }
        let mut current = first.clone();
        current.insert("date", "Thu, 24 Dec 2026 12:00:01 GMT".parse().unwrap());
        w.observe(Submit, &current, false, next).unwrap();
        first.insert("ratelimit", r#""rps";r=0;t=1"#.parse().unwrap());
        first.insert("ratelimit-policy", r#""rps";q=6;w=1"#.parse().unwrap());
        w.observe(Submit, &first, false, next).unwrap();
        w.take_units(Submit, next, 5).unwrap();
        w.observe(Submit, &current, false, next).unwrap();
        assert!(w.take(Submit, next).is_err());
        w.take_units(Submit, next + Duration::from_secs(1), 15)
            .unwrap();
    }

    #[test]
    fn new_second_does_not_bypass_explicit_retry_after() {
        let mut w = Windows::default();
        let now = Instant::now();
        let mut response = budgets(0, 300, 21);
        response.insert("retry-after", "2".parse().unwrap());
        assert!(w.observe(Submit, &response, true, now).is_err());
        let next = now + Duration::from_millis(200);
        w.observe(Submit, &budgets(39, 299, 20), false, next)
            .unwrap();
        assert!(w.take(Cancel, now + Duration::from_secs(1)).is_err());
        w.take(Submit, now + Duration::from_secs(2)).unwrap();
    }

    #[test]
    fn undated_write_balance_expires_without_chaining_to_later_reports() {
        let mut w = Windows::default();
        let now = Instant::now();
        let at = |ms| now + Duration::from_millis(ms);
        w.observe(Submit, &headers(r#""rps";r=7;t=1"#), false, now)
            .unwrap();
        w.observe(Submit, &headers(r#""rps";r=6;t=1"#), false, at(500))
            .unwrap();
        w.take(Submit, at(600)).unwrap();
        w.observe(Submit, &headers(r#""rps";r=39;t=1"#), false, at(900))
            .unwrap();
        assert!(w.take(Submit, at(1100)).is_err());
        w.take(Submit, at(1500)).unwrap();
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
