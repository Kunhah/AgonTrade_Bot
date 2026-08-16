//! A built-in 5x7 bitmap font, used only to *generate* axis-label training
//! data — never to read one.
//!
//! Bundling glyph shapes instead of a font file keeps the trainer hermetic (no
//! font licensing, no per-machine font discovery, byte-identical output on any
//! host). The classifier then generalises off this base through the
//! augmentations in `render`: scaling, stroke weight, blur, JPEG-ish noise and
//! contrast inversion. That is enough for the blocky, high-contrast numerals
//! charting apps draw on their price axis; it is *not* a general OCR engine,
//! which is exactly why `calibrate` refuses to trust an axis fit that does not
//! come out monotone and low-residual.

/// The character vocabulary the glyph head is trained on, in class order.
/// Index in this array **is** the model's class index, so the order is part of
/// the serialized model contract — append, never reorder.
pub const ALPHABET: [char; 18] = [
    '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', '.', ',', '-', 'K', 'M', 'B', '%', ':',
];

/// Glyphs are 5 columns wide, 7 rows tall. Each row is a bitmask with bit 4 as
/// the leftmost column.
pub const GLYPH_WIDTH: usize = 5;
pub const GLYPH_HEIGHT: usize = 7;

/// Returns the 7-row bitmap for a character in `ALPHABET`.
pub fn glyph(character: char) -> Option<[u8; GLYPH_HEIGHT]> {
    let bitmap = match character {
        '0' => [0b01110, 0b10001, 0b10011, 0b10101, 0b11001, 0b10001, 0b01110],
        '1' => [0b00100, 0b01100, 0b00100, 0b00100, 0b00100, 0b00100, 0b01110],
        '2' => [0b01110, 0b10001, 0b00001, 0b00010, 0b00100, 0b01000, 0b11111],
        '3' => [0b11111, 0b00010, 0b00100, 0b00010, 0b00001, 0b10001, 0b01110],
        '4' => [0b00010, 0b00110, 0b01010, 0b10010, 0b11111, 0b00010, 0b00010],
        '5' => [0b11111, 0b10000, 0b11110, 0b00001, 0b00001, 0b10001, 0b01110],
        '6' => [0b00110, 0b01000, 0b10000, 0b11110, 0b10001, 0b10001, 0b01110],
        '7' => [0b11111, 0b00001, 0b00010, 0b00100, 0b01000, 0b01000, 0b01000],
        '8' => [0b01110, 0b10001, 0b10001, 0b01110, 0b10001, 0b10001, 0b01110],
        '9' => [0b01110, 0b10001, 0b10001, 0b01111, 0b00001, 0b00010, 0b01100],
        '.' => [0b00000, 0b00000, 0b00000, 0b00000, 0b00000, 0b01100, 0b01100],
        ',' => [0b00000, 0b00000, 0b00000, 0b00000, 0b00110, 0b00110, 0b00100],
        '-' => [0b00000, 0b00000, 0b00000, 0b11111, 0b00000, 0b00000, 0b00000],
        'K' => [0b10001, 0b10010, 0b10100, 0b11000, 0b10100, 0b10010, 0b10001],
        'M' => [0b10001, 0b11011, 0b10101, 0b10101, 0b10001, 0b10001, 0b10001],
        'B' => [0b11110, 0b10001, 0b10001, 0b11110, 0b10001, 0b10001, 0b11110],
        '%' => [0b11001, 0b11010, 0b00010, 0b00100, 0b01000, 0b01011, 0b10011],
        ':' => [0b00000, 0b01100, 0b01100, 0b00000, 0b01100, 0b01100, 0b00000],
        _ => return None,
    };
    Some(bitmap)
}

/// Class index of a character, or `None` when it is outside the vocabulary.
pub fn class_of(character: char) -> Option<usize> {
    ALPHABET.iter().position(|candidate| *candidate == character)
}

/// The character a class index decodes to.
pub fn char_of(class: usize) -> Option<char> {
    ALPHABET.get(class).copied()
}

/// True when the glyph occupies only the lower part of its cell. Comma and
/// period are the two characters whose *vertical position* carries their
/// identity, so the glyph normaliser must not stretch them to fill the box —
/// doing so makes a period indistinguishable from a zero.
pub fn is_low_glyph(character: char) -> bool {
    matches!(character, '.' | ',')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_alphabet_entry_has_a_glyph() {
        for character in ALPHABET {
            assert!(glyph(character).is_some(), "missing glyph for {character}");
        }
    }

    #[test]
    fn class_round_trips() {
        for (index, character) in ALPHABET.iter().enumerate() {
            assert_eq!(class_of(*character), Some(index));
            assert_eq!(char_of(index), Some(*character));
        }
        assert_eq!(class_of('z'), None);
        assert_eq!(char_of(ALPHABET.len()), None);
    }

    #[test]
    fn glyph_rows_fit_the_declared_width() {
        for character in ALPHABET {
            for row in glyph(character).expect("glyph") {
                assert!(row < (1 << GLYPH_WIDTH), "{character} row overflows width");
            }
        }
    }

    #[test]
    fn digits_are_pairwise_distinct() {
        // Two identical digit bitmaps would put an unlearnable pair in the
        // training set and silently cap OCR accuracy.
        for left in '0'..='9' {
            for right in '0'..='9' {
                if left != right {
                    assert_ne!(glyph(left), glyph(right), "{left} and {right} collide");
                }
            }
        }
    }
}
