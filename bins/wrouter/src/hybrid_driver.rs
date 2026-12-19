//! One driver for the pool's managed lanes: dispatch MASQUE ids to the
//! native MASQUE driver and everything else to the WARP/static driver.

use rr_pool::driver::{LaneDriver, LaneRuntime, ProbeInfo};

use crate::masque_driver::MasqueDriver;
use crate::warp_driver::WarpPoolDriver;

pub struct HybridDriver {
    warp: WarpPoolDriver,
    masque: Option<MasqueDriver>,
}

impl HybridDriver {
    pub fn new(warp: WarpPoolDriver, masque: Option<MasqueDriver>) -> Self {
        Self { warp, masque }
    }

    fn is_masque(lane: &LaneRuntime) -> bool {
        lane.id.starts_with("masque-")
    }
}

impl LaneDriver for HybridDriver {
    fn name(&self) -> &'static str {
        if self.masque.is_some() {
            "warp+masque"
        } else {
            self.warp.name()
        }
    }

    fn start(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
        if Self::is_masque(lane) {
            let driver = self
                .masque
                .as_ref()
                .ok_or_else(|| "masque lane configured but masque driver is off".to_string())?;
            driver.start(lane)
        } else {
            self.warp.start(lane)
        }
    }

    fn probe(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
        if Self::is_masque(lane) {
            let driver = self
                .masque
                .as_ref()
                .ok_or_else(|| "masque lane configured but masque driver is off".to_string())?;
            driver.probe(lane)
        } else {
            self.warp.probe(lane)
        }
    }

    fn stop(&self, lane: &LaneRuntime) {
        if Self::is_masque(lane) {
            if let Some(driver) = &self.masque {
                driver.stop(lane);
            }
        } else {
            self.warp.stop(lane);
        }
    }

    fn note_gate_refused(&self, lane: &LaneRuntime) {
        if Self::is_masque(lane) {
            if let Some(driver) = &self.masque {
                driver.note_gate_refused(lane);
            }
        }
    }

    fn note_gate_ok(&self, lane: &LaneRuntime) {
        if Self::is_masque(lane) {
            if let Some(driver) = &self.masque {
                driver.note_gate_ok(lane);
            }
        }
    }

    fn bound_account(&self, slot: usize) -> Option<String> {
        self.warp.bound_account(slot)
    }

    fn spare_accounts(&self) -> Option<usize> {
        self.warp.spare_accounts()
    }

    fn registered_accounts(&self) -> Option<usize> {
        self.warp.registered_accounts()
    }

    fn owns_accounts(&self) -> bool {
        self.warp.owns_accounts()
    }

    fn lane_running(&self, slot: usize) -> bool {
        // Slot ranges do not overlap between WARP (template) and MASQUE
        // extra seeds; either driver answering live is enough.
        self.warp.lane_running(slot)
            || self
                .masque
                .as_ref()
                .map(|driver| driver.lane_running(slot))
                .unwrap_or(false)
    }
}
