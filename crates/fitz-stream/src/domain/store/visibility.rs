//! Exclusive ends from one read snapshot taken before the family submits a
//! write. A provider can apply locally before completing a strict write.
use super::{encode_global_watermark_key, StreamStore, WatermarkValue};
use std::collections::HashMap;

#[derive(Default)]
pub(super) struct Frontiers {
    pub(super) global: u64,
    pub(super) realms: HashMap<String, u64>,
    pub(super) areas: HashMap<String, HashMap<String, u64>>,
}

impl Frontiers {
    pub(super) fn area(&self, realm: &str, area: &str) -> Option<u64> {
        self.areas.get(realm)?.get(area).copied()
    }
}

impl StreamStore {
    pub(crate) fn capture_frontiers<'a>(
        &self,
        family: u64,
        scopes: impl Iterator<Item = (&'a str, &'a str)>,
    ) -> Result<(), String> {
        self.ensure_layout_activation_for_family(family)?;
        let txn = super::read_support::begin_read_tx(self, family, "commit visibility")?;
        let global = txn
            .get(&encode_global_watermark_key())
            .map_err(|e| format!("read global watermark: {e:?}"))?
            .map_or(Ok(0), |v| WatermarkValue::decode(&v).map(|v| v.watermark))?;
        let mut ends = Frontiers {
            global,
            ..Frontiers::default()
        };
        for (realm, area) in scopes {
            if !ends.realms.contains_key(realm) {
                ends.realms
                    .insert(realm.into(), Self::realm_visible_end_in(&txn, realm)?);
            }
            if ends.area(realm, area).is_none() {
                ends.areas
                    .entry(realm.into())
                    .or_default()
                    .insert(area.into(), Self::area_visible_end_in(&txn, realm, area)?);
            }
        }
        self.visibility.lock().insert(family, ends);
        Ok(())
    }

    pub(crate) fn release_frontiers(&self, family: u64) {
        self.visibility.lock().remove(&family);
    }
}
