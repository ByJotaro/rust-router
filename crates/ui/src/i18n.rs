//! Minimal RU/EN scaffolding. Translations live at the call sites as
//! `tr(lang, "Русский", "English")`, so a missing string cannot drift out of
//! sync with a dictionary file.

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Lang {
    #[default]
    Ru,
    En,
}

impl Lang {
    pub fn code(self) -> &'static str {
        match self {
            Self::Ru => "ru",
            Self::En => "en",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "ru" | "rus" | "russian" => Some(Self::Ru),
            "en" | "eng" | "english" => Some(Self::En),
            _ => None,
        }
    }

    pub fn toggle(self) -> Self {
        match self {
            Self::Ru => Self::En,
            Self::En => Self::Ru,
        }
    }
}

#[inline]
pub fn tr(lang: Lang, ru: &'static str, en: &'static str) -> &'static str {
    match lang {
        Lang::Ru => ru,
        Lang::En => en,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lang_parse_and_toggle_roundtrip() {
        assert_eq!(Lang::parse("RU"), Some(Lang::Ru));
        assert_eq!(Lang::parse("en"), Some(Lang::En));
        assert_eq!(Lang::parse("de"), None);
        assert_eq!(Lang::Ru.toggle(), Lang::En);
        assert_eq!(tr(Lang::Ru, "Главная", "Home"), "Главная");
        assert_eq!(tr(Lang::En, "Главная", "Home"), "Home");
    }
}
