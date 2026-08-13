use std::collections::HashMap;

/// ClickHouse settings passed as URL query parameters.
///
/// Each entry is appended to the request URL as `?key=value` alongside the SQL query.
/// These are ClickHouse settings like `max_threads`, `max_insert_block_size`, etc.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct ChSettings(pub HashMap<String, String>);

impl ChSettings {
    /// Returns `true` if no settings are configured.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl FromIterator<(String, String)> for ChSettings {
    fn from_iter<I: IntoIterator<Item = (String, String)>>(iter: I) -> Self {
        ChSettings(iter.into_iter().collect())
    }
}

impl<K: Into<String>, V: Into<String>> From<Vec<(K, V)>> for ChSettings {
    fn from(vec: Vec<(K, V)>) -> Self {
        ChSettings(vec.into_iter().map(|(k, v)| (k.into(), v.into())).collect())
    }
}

impl IntoIterator for ChSettings {
    type Item = (String, String);
    type IntoIter = std::collections::hash_map::IntoIter<String, String>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a> IntoIterator for &'a ChSettings {
    type Item = (&'a String, &'a String);
    type IntoIter = std::collections::hash_map::Iter<'a, String, String>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

/// Compression method for ClickHouse data transfer.
///
/// Used for both writing Arrow IPC data to ClickHouse (INSERT) and telling
/// ClickHouse to compress query responses. Defaults to [`Lz4`], which maps
/// to the Arrow IPC `LZ4_FRAME` codec — matching ClickHouse's default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, Default)]
pub enum CompressionMethod {
    #[default]
    Lz4,
    Zstd,
    None,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ch_settings_from_vec() {
        let settings: ChSettings = vec![("k1".to_string(), "v1".to_string())].into();
        assert_eq!(settings.0.get("k1").unwrap(), "v1");
    }

    #[test]
    fn ch_settings_from_iter() {
        let settings: ChSettings = vec![
            ("a".to_string(), "1".to_string()),
            ("b".to_string(), "2".to_string()),
        ]
        .into_iter()
        .collect();
        assert_eq!(settings.0.len(), 2);
        assert_eq!(settings.0.get("a").unwrap(), "1");
    }

    #[test]
    fn ch_settings_into_iter() {
        let settings: ChSettings = vec![("x".to_string(), "y".to_string())]
            .into_iter()
            .collect();
        let mut iter = settings.into_iter();
        let (k, v) = iter.next().unwrap();
        assert_eq!(k, "x");
        assert_eq!(v, "y");
        assert!(iter.next().is_none());
    }

    #[test]
    fn ch_settings_is_empty() {
        let settings = ChSettings::default();
        assert!(settings.is_empty());
        let settings: ChSettings = vec![("a".to_string(), "b".to_string())]
            .into_iter()
            .collect();
        assert!(!settings.is_empty());
    }

    #[test]
    fn compression_default() {
        assert_eq!(CompressionMethod::default(), CompressionMethod::Lz4);
    }
}
