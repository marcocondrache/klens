use super::*;

#[test]
fn merge_watermarks_keeps_empty_skips_inverted_and_falls_back_to_the_high() {
    let lows = HashMap::from_iter([
        (
            "orders".to_owned(),
            HashMap::from_iter([(0, 0), (1, 10), (2, 4)]),
        ),
        ("payments".to_owned(), HashMap::from_iter([(0, 1)])),
        ("logs".to_owned(), HashMap::from_iter([(0, 3)])),
        ("audit".to_owned(), HashMap::from_iter([(0, 8)])),
    ]);
    let highs = HashMap::from_iter([
        (
            "orders".to_owned(),
            HashMap::from_iter([(0, 0), (1, 5), (2, 12)]),
        ),
        ("payments".to_owned(), HashMap::from_iter([(1, 9)])),
        ("logs".to_owned(), HashMap::from_iter([(0, 9)])),
        ("audit".to_owned(), HashMap::from_iter([(0, 7)])),
    ]);

    assert_eq!(
        merge_watermarks(&lows, highs),
        HashMap::from_iter([
            (
                "orders".to_owned(),
                HashMap::from_iter([
                    (0, Watermarks { low: 0, high: 0 }),
                    (2, Watermarks { low: 4, high: 12 }),
                ]),
            ),
            (
                "payments".to_owned(),
                HashMap::from_iter([(1, Watermarks { low: 9, high: 9 })]),
            ),
            (
                "logs".to_owned(),
                HashMap::from_iter([(0, Watermarks { low: 3, high: 9 })]),
            ),
        ])
    );
}
