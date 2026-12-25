use reqwest::header::{DATE, HeaderMap, RETRY_AFTER};
use std::time::Duration;
use tokio::time::Instant;

// 同一额度组最多一个在途请求，首次及每次重置后用一笔真实请求获取余额。
#[derive(Default)]
pub(super) struct Quota {
    pub busy: bool,
    pub remaining: Option<u64>,
    pub reset: Option<Instant>,
    minute: Option<i64>,
}

impl Quota {
    pub fn reserve(&mut self, now: Instant) {
        if self.reset.is_some_and(|t| t <= now) {
            self.remaining = None;
            self.reset = None;
        }
        if let Some(left) = &mut self.remaining {
            *left = left.saturating_sub(1);
        }
        self.busy = true;
    }

    pub fn blocked_until(&self, now: Instant) -> Option<Instant> {
        self.reset.filter(|t| self.remaining == Some(0) && *t > now)
    }

    pub fn observe(&mut self, headers: &HeaderMap, limited: bool, now: Instant) {
        let get = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
        let date = headers
            .get(DATE)
            .and_then(|v| chrono::DateTime::parse_from_rfc2822(v.to_str().ok()?).ok());
        let minute = date.map(|d| d.timestamp().div_euclid(60));
        if let (Some(previous), Some(current)) = (self.minute, minute) {
            if current < previous && !limited {
                return;
            }
            if current > previous {
                self.remaining = None;
                self.reset = None;
            }
        }
        self.minute = minute.or(self.minute);
        let rpm = get("ratelimit").unwrap_or("").split(',').find(|part| {
            part.split(';')
                .next()
                .is_some_and(|s| s.trim().trim_matches('"') == "rpm")
        });
        let number = |field: &str, name: &str| -> Option<u64> {
            rpm.and_then(|r| {
                r.split(';')
                    .find_map(|p| p.trim().strip_prefix(field)?.parse().ok())
            })
            .or_else(|| get(name)?.trim().parse().ok())
        };
        let left = number("r=", "ratelimit-remaining");
        let mut delay = number("t=", "ratelimit-reset");
        if limited {
            let retry = headers.get(RETRY_AFTER).and_then(|v| {
                let value = v.to_str().ok()?.trim();
                value.parse::<u64>().ok().or_else(|| {
                    let end = chrono::DateTime::parse_from_rfc2822(value).ok()?;
                    let start =
                        date.map_or_else(|| chrono::Utc::now().timestamp(), |d| d.timestamp());
                    Some((end.timestamp() - start).max(0) as u64)
                })
            });
            delay = delay.max(retry);
        }
        let seconds = delay.unwrap_or(60).max(1);
        let until = now
            .checked_add(Duration::from_secs(seconds))
            .unwrap_or(now + Duration::from_secs(60));
        // 同窗响应存在回跳，只能收紧预扣后的余额。缺失响应头时不假定有无限额度。
        self.remaining = Some(match (limited, left, self.remaining) {
            (true, _, _) => 0,
            (_, Some(n), Some(known)) => n.min(known),
            (_, n, known) => n.or(known).unwrap_or(0),
        });
        self.reset = Some(if limited {
            until
        } else {
            self.reset.map_or(until, |t| t.min(until))
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_sets_the_budget_and_backwards_balances_cannot_refill_it() {
        let now = Instant::now();
        let mut q = Quota::default();
        let mut h = HeaderMap::new();
        h.insert(DATE, "Fri, 25 Dec 2026 13:22:42 GMT".parse().unwrap());
        h.insert("ratelimit", "\"rpm\";r=871;t=18".parse().unwrap());
        q.reserve(now);
        q.observe(&h, false, now);
        assert_eq!(q.remaining, Some(871));
        q.reserve(now);
        q.observe(&h, false, now);
        assert_eq!(q.remaining, Some(870));
        h.insert("ratelimit", "\"rpm\";r=1;t=18".parse().unwrap());
        q.observe(&h, false, now);
        q.reserve(now);
        assert_eq!(q.blocked_until(now), Some(now + Duration::from_secs(18)));
        h.insert(DATE, "Fri, 25 Dec 2026 13:23:00 GMT".parse().unwrap());
        h.insert("ratelimit", "\"rpm\";r=17;t=60".parse().unwrap());
        q.observe(&h, false, now + Duration::from_secs(18));
        assert_eq!(q.remaining, Some(17));
        h.insert(DATE, "Fri, 25 Dec 2026 13:22:55 GMT".parse().unwrap());
        q.observe(&h, false, now + Duration::from_secs(19));
        assert_eq!(q.reset, Some(now + Duration::from_secs(78)));
    }

    #[test]
    fn retry_after_controls_the_pause_without_a_reset_header() {
        let now = Instant::now();
        let mut q = Quota::default();
        let mut h = HeaderMap::new();
        h.insert(RETRY_AFTER, "3".parse().unwrap());
        q.observe(&h, true, now);
        assert_eq!(q.blocked_until(now), Some(now + Duration::from_secs(3)));
        h.insert(DATE, "Fri, 25 Dec 2026 13:22:42 GMT".parse().unwrap());
        h.insert(
            RETRY_AFTER,
            "Fri, 25 Dec 2026 13:22:49 GMT".parse().unwrap(),
        );
        q.observe(&h, true, now);
        assert_eq!(q.blocked_until(now), Some(now + Duration::from_secs(7)));
        h.insert("ratelimit-reset", "11".parse().unwrap());
        q.observe(&h, true, now);
        assert_eq!(q.blocked_until(now), Some(now + Duration::from_secs(11)));
    }

    #[test]
    fn simple_headers_and_429_pause_until_reset_then_probe() {
        let now = Instant::now();
        let mut q = Quota::default();
        let mut h = HeaderMap::new();
        h.insert("ratelimit-remaining", "93".parse().unwrap());
        h.insert("ratelimit-reset", "7".parse().unwrap());
        q.observe(&h, false, now);
        assert_eq!(q.remaining, Some(93));
        q.observe(&h, true, now);
        assert_eq!(q.blocked_until(now), Some(now + Duration::from_secs(7)));
        let later = now + Duration::from_secs(7);
        assert_eq!(q.blocked_until(later), None);
        q.reserve(later);
        assert_eq!(q.remaining, None);
        q.observe(&HeaderMap::new(), false, later);
        assert!(q.blocked_until(later).is_some());
    }
}
