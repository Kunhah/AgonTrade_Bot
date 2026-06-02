// Desk input validation.

pub const MAX_DESK_NAME_LEN: usize = 64;
pub const MAX_DESK_DESCRIPTION_LEN: usize = 512;

#[derive(Debug, thiserror::Error)]
pub enum ValidationError {
    #[error("desk name must be 1..={max} non-blank characters (got {got})")]
    Name { got: usize, max: usize },
    #[error("desk description must be 0..={max} characters (got {got})")]
    Description { got: usize, max: usize },
}

pub fn validate_name(value: &str) -> Result<(), ValidationError> {
    let trimmed = value.trim();
    let count = value.chars().count();
    if trimmed.is_empty() || count > MAX_DESK_NAME_LEN {
        return Err(ValidationError::Name {
            got: count,
            max: MAX_DESK_NAME_LEN,
        });
    }
    Ok(())
}

pub fn validate_description(value: &str) -> Result<(), ValidationError> {
    let count = value.chars().count();
    if count > MAX_DESK_DESCRIPTION_LEN {
        return Err(ValidationError::Description {
            got: count,
            max: MAX_DESK_DESCRIPTION_LEN,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn name_accepts_one_to_max_chars() {
        assert!(validate_name("Alpha Desk").is_ok());
        assert!(validate_name("X").is_ok());
        assert!(validate_name(&"a".repeat(MAX_DESK_NAME_LEN)).is_ok());
    }

    #[test]
    fn name_rejects_blank_or_too_long() {
        assert!(validate_name("").is_err());
        assert!(validate_name("   ").is_err());
        assert!(validate_name(&"a".repeat(MAX_DESK_NAME_LEN + 1)).is_err());
    }

    #[test]
    fn description_allows_empty() {
        assert!(validate_description("").is_ok());
    }

    #[test]
    fn description_rejects_over_max() {
        assert!(validate_description(&"a".repeat(MAX_DESK_DESCRIPTION_LEN + 1)).is_err());
        assert!(validate_description(&"a".repeat(MAX_DESK_DESCRIPTION_LEN)).is_ok());
    }
}
