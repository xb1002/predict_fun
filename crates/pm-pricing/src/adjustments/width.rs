use super::Input;
use std::collections::VecDeque;

#[derive(Clone, Copy)]
struct Point {
    sec: i64,
    ms: i64,
    h: f64,
    rv: f64,
}

impl Point {
    fn band(self) -> usize {
        [30., 60., 120., 180., 240., 300.].partition_point(|t| *t < self.h)
    }

    fn revision(self, (first, last): (Self, Self)) -> Option<f64> {
        if self.sec != last.sec + 1
            || self.ms - last.ms > 1500
            || first.h - last.h <= 0.05
            || self.band() != last.band()
            || first.band() != last.band()
        {
            return None;
        }
        let slope = (last.rv - first.rv) / (last.h - first.h);
        let old = last.rv + slope * (self.h - last.h);
        if old <= 0. || !old.is_finite() || self.rv <= 0. {
            return None;
        }
        Some((0.5 * (self.rv / old).ln()).clamp(-0.25, 0.25).powi(2))
    }
}

#[derive(Clone, Default)]
pub(super) struct Width {
    frame: Option<(Point, Point)>,
    history: VecDeque<(i64, f64)>,
    sum: f64,
    scale: f64,
}

fn center(s: f64) -> f64 {
    1. / (s.cosh() * (2. * s).cosh().sqrt())
}

impl Width {
    pub(super) fn update(&mut self, s: &Input, reference: &[Option<f64>; 300]) -> f64 {
        let p = Point {
            sec: s.rv_at / 1_000_000_000,
            ms: s.ms(),
            h: s.horizon,
            rv: s.rv_mean,
        };
        if let Some((_, last)) = &mut self.frame {
            if p.sec == last.sec {
                *last = p;
                return self.scale;
            }
            if p.sec < last.sec {
                *self = Self::default();
            }
        }
        // 同源秒只取首个状态。上一秒的首末两点用于排除剩余期限自然缩短的影响。
        let change = self.frame.replace((p, p)).and_then(|pair| p.revision(pair));
        self.scale = 1.;
        while self.history.front().is_some_and(|r| r.0 <= p.sec - 60) {
            self.sum -= self.history.pop_front().unwrap().1;
        }
        if let Some(v) = change {
            self.history.push_back((p.sec, v));
            self.sum += v;
            let n = self.history.len();
            if n >= 30
                && let Some(s0) = reference[p.h.ceil() as usize - 1]
            {
                let q = (self.sum / n as f64).max(0.);
                let sigma = (q * p.h / 3.).sqrt().min(0.25);
                self.scale = center(sigma) / center(s0);
            }
        }
        self.scale
    }
}
