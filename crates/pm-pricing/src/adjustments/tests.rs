use super::*;

fn at(ms: i64) -> Input {
    Input {
        at: ms * 1_000_000,
        spot: 100.,
        horizon: 300. - ms as f64 * 0.001,
        base: 0.6,
        p0: 0.1,
        spot_age_ns: 0,
        book_age_ns: 0,
        obi: Some(0.5),
        smoothed_obi: Some(0.25),
        mid: Some(0.5),
        rv_at: (ms / 1000 - 1) * 1_000_000_000,
        rv_mean: 1e-8,
    }
}

#[test]
fn disabled_is_bit_exact_and_never_reprices() {
    let mut disabled = Adjustments::new(&Config::default(), None).unwrap();
    for p in [0., 0.0000001, 0.5, 0.667, 0.9999999, 1.] {
        let q = disabled
            .update(&Input { base: p, ..at(1) }, |_| unreachable!())
            .unwrap();
        assert_eq!(p.to_bits(), q.fair.to_bits());
    }
}

#[test]
fn integrate_previous_depth_and_reset_after_gap() {
    let mut d = DepthFilter::new(0, 20);
    d.observe(0, Some(0.8), Some(10.));
    d.observe(1_000_000, Some(-0.8), Some(100.));
    assert_eq!(d.value(1_000_000), Some(0.8f32 as f64));
    assert!((d.value(21_000_000).unwrap() + 36. / 55.).abs() < 2e-8);
    assert!(d.value(501_000_001).is_some());
    assert!(d.value(1_001_000_000).is_none());
    d.observe(1_001_000_000, Some(0.5), Some(10.));
    assert_eq!(d.value(1_001_000_000), Some(0.5));
    d.observe(1_001_000_000, Some(0.), None);
    assert!(d.value(1_001_000_000).is_none());
}

#[test]
fn bias_is_lagged_and_previews_are_read_only() {
    let config = Config {
        market_bias: Some(MarketBias { enabled: true }),
        ..Config::default()
    };
    let mut state = Adjustments::new(&config, None).unwrap();
    let mut other = state.clone();
    let base = state.update(&at(0), |_| unreachable!()).unwrap();
    assert_eq!(base.fair, 0.6);
    let tick = Input {
        mid: Some(0.99),
        ..at(500)
    };
    let expected = state.preview(&tick, |_| unreachable!()).unwrap();
    assert_eq!(
        expected,
        state.preview(&at(500), |_| unreachable!()).unwrap()
    );
    assert_eq!(expected, state.update(&tick, |_| unreachable!()).unwrap());
    assert!(expected.fair < 0.6);
    assert_eq!(base, other.update(&at(500), |_| unreachable!()).unwrap());
    let one_sided = Input {
        mid: None,
        ..at(900)
    };
    assert_eq!(
        state
            .update(&one_sided, |_| unreachable!())
            .unwrap()
            .market_bias,
        expected.market_bias
    );
    assert_eq!(
        state
            .update(&at(5500), |_| unreachable!())
            .unwrap()
            .market_bias,
        0.
    );
}

#[test]
fn width_uses_distinct_rv_seconds_and_not_direction_or_bias() {
    let config = Config {
        dynamic_width: Some(DynamicWidth {
            enabled: true,
            reference: "profile".into(),
        }),
        ..Config::default()
    };
    let mut w = Adjustments::new(&config, Some(Arc::new([Some(0.1); 300]))).unwrap();
    for ms in (0..30000).step_by(250) {
        assert_eq!(w.update(&at(ms), |_| unreachable!()).unwrap().fair, 0.6);
    }
    let r = w
        .update(&at(30000), |a| {
            assert!(a > 1.);
            0.58
        })
        .unwrap();
    assert_eq!(r.fair, 0.58);
    assert_eq!(
        w.update(&at(30001), |_| 0.57).unwrap().width_scale,
        r.width_scale
    );
    assert_eq!(
        w.update(&at(32000), |_| unreachable!())
            .unwrap()
            .width_scale,
        1.
    );
}

fn spot_config() -> Config {
    Config {
        spot_obi: Some(SpotObi {
            enabled: true,
            coefficient: 0.7,
            depth_half_life_ms: 20,
            tolerance_cents: 0.5,
        }),
        ..Config::default()
    }
}

#[test]
fn obi_fades_once_per_source_age_and_drops_the_old_tolerance_at_one_second() {
    let mut state = Adjustments::new(&spot_config(), None).unwrap();
    let mut sample = |ms: i64, age: i64, value: f64| {
        let x = Input {
            spot_age_ns: age * 1_000_000,
            smoothed_obi: Some(value),
            ..at(ms)
        };
        state.update(&x, |_| unreachable!()).unwrap().spot_delta
    };
    sample(0, 0, 0.25);
    let initial = sample(500, 500, 0.25).unwrap();
    assert!(initial > 0.);
    for (t, fraction) in [(600, 0.8), (750, 0.5), (750, 0.5), (900, 0.2), (999, 0.002)] {
        assert!((sample(t, t, 0.25).unwrap() - initial * fraction).abs() < 1e-14);
    }
    assert_eq!(sample(1000, 1000, 0.25), None);
    assert_eq!(sample(1001, 0, 0.), Some(0.));
}

#[test]
fn bias_uses_the_observed_book_clock_and_never_learns_a_gap() {
    let mut bias = Bias::default();
    let sample = |ms: i64| Input {
        book_age_ns: ms * 1_000_000,
        ..at(ms)
    };
    assert_eq!(bias.update(&sample(0), 0.6), 0.);
    let g = bias.update(&sample(500), 0.6);
    let mut sparse = bias.clone();
    let mut resume = bias.clone();
    assert!(g > 0.);
    for (t, ratio) in [
        (1000, 0.6021105067090614),
        (1500, 0.3607783298505829),
        (3000, 0.0717733317799379),
        (5000, 0.),
    ] {
        let decayed = bias.update(&sample(t), 0.1);
        assert!((decayed - g * ratio).abs() < 1e-14);
        if t == 1000 {
            assert_eq!(resume.update(&sample(t), 0.9), decayed);
            assert_eq!(resume.update(&at(t), 0.9), decayed);
            assert_eq!(sparse.update(&at(t), 0.9), decayed);
            assert!(resume.update(&at(t + 100), 0.9) > decayed);
        }
    }
    assert_eq!(bias.update(&at(5100), 0.9), 0.);
}

#[test]
fn stale_or_missing_depth_removes_only_the_obi_correction() {
    let mut state = Adjustments::new(&spot_config(), None).unwrap();
    assert!(state.update(&at(0), |_| unreachable!()).unwrap().fair > 0.6);
    for x in [
        Input {
            obi: None,
            ..at(100)
        },
        Input {
            smoothed_obi: None,
            ..at(200)
        },
    ] {
        let result = state.update(&x, |_| unreachable!()).unwrap();
        assert_eq!(result.fair, 0.6);
        assert_eq!(result.obi_missing, x.obi.is_none());
        assert_eq!(result.depth_missing, x.smoothed_obi.is_none());
        assert!(!result.mid_missing);
    }
}
