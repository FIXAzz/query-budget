use std::{
    collections::BTreeMap,
    fmt,
    sync::{Arc, Mutex},
};

use datafusion::{
    common::{DataFusionError, Result},
    execution::memory_pool::{MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation},
};
use serde::Serialize;

/// The state of one limit and its registered DataFusion consumers.
#[derive(Clone, Debug, Serialize)]
pub struct Usage {
    pub limit: usize,
    pub reserved: usize,
    pub peak: usize,
    pub admitted_peak: usize,
    pub denied: u64,
    pub infallible_over_limit: u64,
    pub consumers: usize,
}

impl Usage {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            reserved: 0,
            peak: 0,
            admitted_peak: 0,
            denied: 0,
            infallible_over_limit: 0,
            consumers: 0,
        }
    }

    fn has_capacity(&self, additional: usize) -> bool {
        additional <= self.limit.saturating_sub(self.reserved)
    }

    fn charge(&mut self, additional: usize) {
        self.reserved = self
            .reserved
            .checked_add(additional)
            .expect("native memory reservation overflow");
        self.peak = self.peak.max(self.reserved);
    }

    fn release(&mut self, released: usize) {
        self.reserved = self
            .reserved
            .checked_sub(released)
            .expect("native memory reservation accounting underflow");
    }
}

/// A consistent view of the global counter and all group counters.
#[derive(Clone, Debug, Serialize)]
pub struct Snapshot {
    pub global: Usage,
    pub groups: BTreeMap<String, Usage>,
}

#[derive(Clone, Debug)]
pub struct Budget {
    ledger: Arc<Mutex<Snapshot>>,
}

impl Budget {
    pub fn new(limit: usize) -> Result<Self> {
        if limit == 0 {
            return Err(DataFusionError::Configuration(
                "The global memory limit must be positive".into(),
            ));
        }
        Ok(Self {
            ledger: Arc::new(Mutex::new(Snapshot {
                global: Usage::new(limit),
                groups: BTreeMap::new(),
            })),
        })
    }

    /// Create a pool handle once per group and share it across that group's sessions.
    pub fn group(&self, name: &str, limit: usize) -> Result<Arc<dyn MemoryPool>> {
        let mut ledger = self.ledger.lock().expect("budget ledger poisoned");
        if name.trim().is_empty() || limit == 0 || limit > ledger.global.limit {
            return Err(DataFusionError::Configuration(
                "A group needs a name and a positive limit within the global limit".into(),
            ));
        }
        if ledger.groups.contains_key(name) {
            return Err(DataFusionError::Configuration(format!(
                "Memory group {name:?} already exists"
            )));
        }
        ledger.groups.insert(name.to_owned(), Usage::new(limit));
        Ok(Arc::new(GroupPool {
            budget: self.clone(),
            group: name.to_owned(),
        }))
    }

    pub fn snapshot(&self) -> Snapshot {
        self.ledger.lock().expect("budget ledger poisoned").clone()
    }
}

#[derive(Debug)]
struct GroupPool {
    budget: Budget,
    group: String,
}

impl GroupPool {
    fn update<T>(&self, update: impl FnOnce(&mut Usage, &mut Usage) -> T) -> T {
        let mut ledger = self.budget.ledger.lock().expect("budget ledger poisoned");
        let Snapshot { global, groups } = &mut *ledger;
        let group = groups
            .get_mut(&self.group)
            .expect("registered memory group missing");
        update(global, group)
    }
}

impl fmt::Display for GroupPool {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "Query Budget group {}", self.group)
    }
}

impl MemoryPool for GroupPool {
    fn name(&self) -> &str {
        &self.group
    }

    fn register(&self, _: &MemoryConsumer) {
        self.update(|global, group| {
            global.consumers += 1;
            group.consumers += 1;
        });
    }

    fn unregister(&self, _: &MemoryConsumer) {
        self.update(|global, group| {
            global.consumers -= 1;
            group.consumers -= 1;
        });
    }

    fn grow(&self, _: &MemoryReservation, additional: usize) {
        // DataFusion's infallible path must account for memory already committed
        // by an operator. Future fallible requests still see the entire charge.
        self.update(|global, group| {
            if !global.has_capacity(additional) {
                global.infallible_over_limit += 1;
            }
            if !group.has_capacity(additional) {
                group.infallible_over_limit += 1;
            }
            global.charge(additional);
            group.charge(additional);
        });
    }

    fn shrink(&self, _: &MemoryReservation, released: usize) {
        self.update(|global, group| {
            global.release(released);
            group.release(released);
        });
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        if additional == 0 {
            return Ok(());
        }
        self.update(|global, group| {
            let consumer = reservation.consumer().name();
            if !group.has_capacity(additional) {
                group.denied += 1;
                return Err(DataFusionError::ResourcesExhausted(format!(
                    "group {:?} denied {additional} bytes for {consumer} ({} of {} reserved)",
                    self.group, group.reserved, group.limit
                )));
            }
            if !global.has_capacity(additional) {
                global.denied += 1;
                return Err(DataFusionError::ResourcesExhausted(format!(
                    "global limit denied {additional} bytes for {consumer} in {:?} ({} of {} reserved)",
                    self.group, global.reserved, global.limit
                )));
            }
            global.charge(additional);
            group.charge(additional);
            global.admitted_peak = global.admitted_peak.max(global.reserved);
            group.admitted_peak = group.admitted_peak.max(group.reserved);
            Ok(())
        })
    }

    fn reserved(&self) -> usize {
        self.update(|_, group| group.reserved)
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.update(|_, group| group.limit))
    }
}
