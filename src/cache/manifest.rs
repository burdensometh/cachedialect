use super::entry::CacheKey;
use crate::dialect::{encode_values, Expr, Value};
use std::collections::BTreeMap;

/// Static description of an aggregate query, shared by every group entry and
/// by the manifest that tracks which groups exist.
#[derive(Clone, Debug)]
pub struct AggregateTemplate {
    pub table: String,
    pub predicate: Expr,
    pub params: Vec<Value>,
    pub group_columns: Vec<String>,
}

/// The set of groups an aggregate query can produce, versioned by cache
/// generation. A pinned read view sees the group set that was current at its
/// own generation, so a group added or retired later never leaks into it.
#[derive(Clone, Debug)]
pub struct AggregateManifest {
    pub table: String,
    pub predicate: Expr,
    pub params: Vec<Value>,
    pub group_columns: Vec<String>,
    versions: Vec<ManifestVersion>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ManifestVersion {
    generation: u64,
    /// Encoded group key -> decoded group values.
    groups: BTreeMap<String, Vec<Value>>,
}

impl AggregateManifest {
    pub fn new(
        template: AggregateTemplate,
        generation: u64,
        groups: BTreeMap<String, Vec<Value>>,
    ) -> Self {
        Self {
            table: template.table,
            predicate: template.predicate,
            params: template.params,
            group_columns: template.group_columns,
            versions: vec![ManifestVersion { generation, groups }],
        }
    }

    /// Groups visible at `generation`; `None` when the manifest is younger
    /// than the view.
    pub fn groups_at(&self, generation: u64) -> Option<&BTreeMap<String, Vec<Value>>> {
        self.versions
            .iter()
            .rev()
            .find(|v| v.generation <= generation)
            .map(|v| &v.groups)
    }

    /// Records that a change made `values` a live group at `generation`.
    /// Idempotent: an already-known group leaves the manifest untouched.
    pub fn add_group(&mut self, values: Vec<Value>, generation: u64) {
        let encoded = encode_values(&values);
        let last = self.versions.len() - 1;
        if self.versions[last].generation == generation {
            self.versions[last].groups.entry(encoded).or_insert(values);
        } else if !self.versions[last].groups.contains_key(&encoded) {
            let mut groups = self.versions[last].groups.clone();
            groups.insert(encoded, values);
            self.versions.push(ManifestVersion { generation, groups });
        }
    }

    /// Replaces the current group set with the outcome of a full execution.
    /// Groups that no longer appear (their last row left) stop being visible
    /// from `generation` on; earlier versions stay readable for pinned views.
    pub fn sync_groups(&mut self, groups: BTreeMap<String, Vec<Value>>, generation: u64) {
        let last = self.versions.len() - 1;
        if self.versions[last].groups == groups {
            return;
        }
        if self.versions[last].generation == generation {
            self.versions[last].groups = groups;
        } else {
            self.versions.push(ManifestVersion { generation, groups });
        }
    }

    /// Drops versions no pinned view at or after `oldest_view` can observe.
    pub fn prune_before(&mut self, oldest_view: u64) {
        let keep_from = self
            .versions
            .partition_point(|v| v.generation <= oldest_view)
            .saturating_sub(1);
        if keep_from > 0 {
            self.versions.drain(0..keep_from);
        }
    }
}

/// Cache key of the entry holding one group's aggregates. The group key is
/// appended to the query-level bound values, so groups of the same query
/// never collide and different queries never share group entries.
pub fn group_cache_key(query_key: &CacheKey, encoded_group: &str) -> CacheKey {
    CacheKey {
        fingerprint: query_key.fingerprint.clone(),
        bound: format!("{}|grp:{}", query_key.bound, encoded_group),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn template() -> AggregateTemplate {
        AggregateTemplate {
            table: "accounts".into(),
            predicate: Expr::True,
            params: Vec::new(),
            group_columns: vec!["region".into()],
        }
    }

    fn group(values: &[&str]) -> Vec<Value> {
        values.iter().map(|v| Value::Text((*v).into())).collect()
    }

    fn keys(manifest: &AggregateManifest, generation: u64) -> Vec<Vec<Value>> {
        manifest
            .groups_at(generation)
            .map(|groups| groups.values().cloned().collect())
            .unwrap_or_default()
    }

    #[test]
    fn versions_keep_pinned_generations_readable() {
        let mut manifest = AggregateManifest::new(template(), 1, BTreeMap::new());
        manifest.sync_groups(BTreeMap::from([("s:4:east".into(), group(&["east"]))]), 1);
        manifest.add_group(group(&["west"]), 2);
        assert_eq!(keys(&manifest, 1), vec![group(&["east"])]);
        assert_eq!(
            keys(&manifest, 2),
            vec![group(&["east"]), group(&["west"])],
            "a group added later is invisible to the pinned generation"
        );
        manifest.sync_groups(BTreeMap::from([("s:4:west".into(), group(&["west"]))]), 3);
        assert_eq!(keys(&manifest, 2), vec![group(&["east"]), group(&["west"])]);
        assert_eq!(keys(&manifest, 3), vec![group(&["west"])]);
    }

    #[test]
    fn add_group_is_idempotent_within_a_generation() {
        let mut manifest = AggregateManifest::new(template(), 1, BTreeMap::new());
        manifest.add_group(group(&["east"]), 2);
        manifest.add_group(group(&["east"]), 2);
        manifest.add_group(group(&["east"]), 3);
        assert_eq!(manifest.versions.len(), 2);
    }

    #[test]
    fn prune_keeps_newest_visible_and_all_newer_versions() {
        let mut manifest = AggregateManifest::new(template(), 1, BTreeMap::new());
        manifest.add_group(group(&["east"]), 2);
        manifest.add_group(group(&["west"]), 3);
        manifest.add_group(group(&["north"]), 5);
        manifest.prune_before(3);
        assert_eq!(manifest.versions.len(), 2);
        assert!(manifest.groups_at(2).is_none() || keys(&manifest, 2) == keys(&manifest, 3));
        assert_eq!(
            keys(&manifest, 5),
            vec![group(&["east"]), group(&["west"]), group(&["north"])],
            "encoded-key order: s:4:east < s:4:west < s:5:north"
        );
    }
}
