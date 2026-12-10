use std::collections::BTreeSet;

/// Parse one-based item numbers and inclusive ranges such as `12-20 23-30`.
/// The returned indexes are zero-based, sorted, and contain no duplicates.
pub fn parse_ranges(input: &str, result_count: usize) -> Result<Vec<usize>, String> {
    let mut selected = BTreeSet::new();
    let tokens = input
        .split(|character: char| character.is_whitespace() || character == ',')
        .filter(|token| !token.is_empty());

    for token in tokens {
        let (start, end) = if let Some((start_text, end_text)) = token.split_once('-') {
            if end_text.contains('-') {
                return Err(format!("Invalid range '{token}'. Use the format 12-20."));
            }

            let start = start_text
                .parse::<usize>()
                .map_err(|_| format!("Invalid start number in '{token}'."))?;
            let end = end_text
                .parse::<usize>()
                .map_err(|_| format!("Invalid end number in '{token}'."))?;
            (start, end)
        } else {
            let number = token
                .parse::<usize>()
                .map_err(|_| format!("Invalid selection '{token}'. Use a number or a range such as 12-20."))?;
            (number, number)
        };

        if start == 0 || end == 0 {
            return Err("Result numbers start at 1; zero is not valid.".to_owned());
        }
        if start > end {
            return Err(format!("The range '{token}' is reversed; the start must be less than or equal to the end."));
        }
        if end > result_count {
            return Err(format!(
                "'{token}' is outside the available results (1-{result_count})."
            ));
        }

        for number in start..=end {
            selected.insert(number - 1);
        }
    }

    if selected.is_empty() {
        return Err("Enter at least one result number or range.".to_owned());
    }

    Ok(selected.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::parse_ranges;

    #[test]
    fn parses_multiple_ranges() {
        assert_eq!(
            parse_ranges("12-20 23-30", 40).unwrap(),
            (11..20).chain(22..30).collect::<Vec<_>>()
        );
    }

    #[test]
    fn removes_duplicates_and_sorts_results() {
        assert_eq!(
            parse_ranges("5-7 6-8 2", 10).unwrap(),
            vec![1, 4, 5, 6, 7]
        );
    }

    #[test]
    fn accepts_single_numbers_and_commas() {
        assert_eq!(parse_ranges("2, 4-5 8", 10).unwrap(), vec![1, 3, 4, 7]);
    }

    #[test]
    fn rejects_invalid_ranges() {
        assert!(parse_ranges("0-2", 10).is_err());
        assert!(parse_ranges("5-3", 10).is_err());
        assert!(parse_ranges("2-11", 10).is_err());
        assert!(parse_ranges("abc", 10).is_err());
        assert!(parse_ranges("", 10).is_err());
    }
}
