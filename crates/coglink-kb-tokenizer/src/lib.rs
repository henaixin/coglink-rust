//! Versioned tokenization shared by the center and the client index.

use serde::{Deserialize, Serialize};

pub const CRATE_NAME: &str = "coglink-kb-tokenizer";
pub const TOKENIZER_VERSION: &str = "fts5-cjk-v1";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenizedText {
    pub version: String,
    pub tokens: String,
}

pub fn tokenize(input: &str) -> String {
    let mut tokens = Vec::new();
    let mut latin = String::new();
    let flush = |latin: &mut String, tokens: &mut Vec<String>| {
        if !latin.is_empty() {
            tokens.push(std::mem::take(latin));
        }
    };
    for character in input.chars() {
        if character.is_ascii_alphanumeric() || character == '_' {
            latin.push(character.to_ascii_lowercase());
        } else {
            flush(&mut latin, &mut tokens);
            if is_cjk(character) {
                tokens.push(character.to_string());
            }
        }
    }
    flush(&mut latin, &mut tokens);
    tokens.join(" ")
}

pub fn tokenize_versioned(input: &str) -> TokenizedText {
    TokenizedText {
        version: TOKENIZER_VERSION.into(),
        tokens: tokenize(input),
    }
}

fn is_cjk(character: char) -> bool {
    matches!(character as u32, 0x3400..=0x4dbf | 0x4e00..=0x9fff | 0xf900..=0xfaff)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokenizes_cjk_and_ascii_without_losing_boundaries() {
        assert_eq!(
            tokenize("错误码 E_BUSY：队列满"),
            "错 误 码 e_busy 队 列 满"
        );
    }

    #[test]
    fn tokenization_version_is_carried_with_result() {
        assert_eq!(tokenize_versioned("Hello").version, TOKENIZER_VERSION);
    }
}
