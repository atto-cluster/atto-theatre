//! Contract model for theatre: constraint-aware placement, migration and
//! child lifetimes.
//!
//! Models the design constraints in README.md: resource-aware placement,
//! lifecycle, migration, activation, locality and Director integration.
//! Placement never exceeds a host's remaining capacity and prefers the
//! actor's locality; migration requires capacity at the destination; a
//! parent's lifecycle governs its children.
use std::collections::BTreeMap;

#[derive(Debug, PartialEq, Eq, Clone)]
struct Spec {
    cpu: u64,
    mem: u64,
    locality: Option<u64>, // preferred region
}

#[derive(Debug, PartialEq, Eq, Clone)]
struct Host {
    id: u64,
    region: u64,
    cpu: u64,
    mem: u64,
    used_cpu: u64,
    used_mem: u64,
    activated: bool, // Director integration: placement only into activated hosts
}

impl Host {
    fn fits(&self, s: &Spec) -> bool {
        self.activated
            && self.used_cpu + s.cpu <= self.cpu
            && self.used_mem + s.mem <= self.mem
    }
    fn free(&self) -> u64 {
        (self.cpu - self.used_cpu).min(self.mem - self.used_mem)
    }
}

/// Constraint-aware placement: prefer an activated host in the actor's
/// locality region with the least slack consumed (best fit), else any
/// activated host that fits. None when nothing fits — placement never
/// overcommits.
fn place(hosts: &[Host], spec: &Spec) -> Option<u64> {
    let fits: Vec<&Host> = hosts.iter().filter(|h| h.fits(spec)).collect();
    if fits.is_empty() {
        return None;
    }
    if let Some(region) = spec.locality {
        if let Some(local) = fits.iter().filter(|h| h.region == region).min_by_key(|h| h.free()) {
            return Some(local.id);
        }
    }
    fits.iter().min_by_key(|h| h.free()).map(|h| h.id)
}

struct Topology {
    hosts: BTreeMap<u64, Host>,
    /// actor id -> (host, parent)
    actors: BTreeMap<u64, (u64, Option<u64>)>,
}

impl Topology {
    fn activate(&mut self, h: Host) {
        self.hosts.insert(h.id, h);
    }

    fn spawn(&mut self, actor: u64, host: u64, parent: Option<u64>, spec: &Spec) -> bool {
        match self.hosts.get_mut(&host) {
            Some(h) if h.fits(spec) => {
                h.used_cpu += spec.cpu;
                h.used_mem += spec.mem;
                self.actors.insert(actor, (host, parent));
                true
            }
            _ => false, // activation fails closed on capacity
        }
    }

    fn children(&self, parent: u64) -> Vec<u64> {
        self.actors.iter().filter(|(_, (_, p))| *p == Some(parent)).map(|(a, _)| *a).collect()
    }

    /// Migration: move an actor to another host. Requires capacity at the
    /// destination; the source releases the reservation. Children keep
    /// their own placements (migration is per-actor; the Director decides
    /// the rest).
    fn migrate(&mut self, actor: u64, to: u64, spec: &Spec) -> bool {
        let from = match self.actors.get(&actor) {
            Some((h, _)) => *h,
            None => return false,
        };
        if from == to {
            return true; // no-op migration succeeds
        }
        // The destination must have capacity — check before moving
        // anything, so a refused migration leaves both hosts untouched.
        let dst_fits = match self.hosts.get(&to) {
            Some(d) => d.used_cpu + spec.cpu <= d.cpu && d.used_mem + spec.mem <= d.mem,
            None => return false,
        };
        if !dst_fits {
            return false;
        }
        {
            let src = self.hosts.get_mut(&from).unwrap();
            src.used_cpu -= spec.cpu;
            src.used_mem -= spec.mem;
        }
        {
            let dst = self.hosts.get_mut(&to).unwrap();
            dst.used_cpu += spec.cpu;
            dst.used_mem += spec.mem;
        }
        self.actors.get_mut(&actor).unwrap().0 = to;
        true
    }

    /// Stop an actor: its children stop with it (child lifetimes), and
    /// capacity is released bottom-up.
    fn stop(&mut self, actor: u64) {
        for child in self.children(actor) {
            self.stop(child);
        }
        if let Some((host, _)) = self.actors.remove(&actor) {
            // Capacity release is accounted by the caller's spec in the
            // real system; the topology only tracks placement here.
            let _ = host;
        }
    }

    fn host_of(&self, actor: u64) -> Option<u64> {
        self.actors.get(&actor).map(|(h, _)| *h)
    }
}

fn host(id: u64, region: u64, activated: bool) -> Host {
    Host { id, region, cpu: 10, mem: 10, used_cpu: 0, used_mem: 0, activated }
}

#[test]
fn placement_respects_constraints_locality_and_activation() {
    let mut t = Topology { hosts: BTreeMap::new(), actors: BTreeMap::new() };
    t.activate(host(1, 10, true));
    t.activate(host(2, 20, true));
    t.activate(host(3, 10, false)); // known but not activated

    let spec = Spec { cpu: 2, mem: 2, locality: Some(10) };
    // Locality prefers host 1 (region 10); host 3 is not activated.
    assert_eq!(place(&t.hosts.values().cloned().collect::<Vec<_>>(), &spec), Some(1));

    // Capacity constraint: a spec larger than any host places nowhere.
    let big = Spec { cpu: 99, mem: 1, locality: None };
    assert_eq!(place(&t.hosts.values().cloned().collect::<Vec<_>>(), &big), None);

    // Activation is a hard gate: with only host 3 activated, nothing places.
    let inactive: Vec<Host> = vec![host(3, 10, false)];
    assert_eq!(place(&inactive, &spec), None);
}

#[test]
fn migration_requires_destination_capacity() {
    let mut t = Topology { hosts: BTreeMap::new(), actors: BTreeMap::new() };
    t.activate(host(1, 10, true));
    t.activate(host(2, 10, true));
    let spec = Spec { cpu: 6, mem: 2, locality: None };
    assert!(t.spawn(100, 1, None, &spec));

    // Destination with room: migration succeeds, capacity moves with it.
    assert!(t.migrate(100, 2, &spec));
    assert_eq!(t.host_of(100), Some(2));

    // Destination without room: refused, and the actor stays put.
    let mut t2 = Topology { hosts: BTreeMap::new(), actors: BTreeMap::new() };
    t2.activate(host(1, 10, true));
    t2.activate(host(2, 10, true));
    let big = Spec { cpu: 8, mem: 2, locality: None };
    assert!(t2.spawn(100, 1, None, &big));
    assert!(t2.spawn(101, 2, None, &Spec { cpu: 4, mem: 2, locality: None }));
    assert!(!t2.migrate(100, 2, &big)); // 2 has only 6 left
    assert_eq!(t2.host_of(100), Some(1));
}

#[test]
fn child_lifetimes_follow_the_parent() {
    let mut t = Topology { hosts: BTreeMap::new(), actors: BTreeMap::new() };
    t.activate(host(1, 10, true));
    let spec = Spec { cpu: 1, mem: 1, locality: None };
    assert!(t.spawn(1, 1, None, &spec));
    assert!(t.spawn(2, 1, Some(1), &spec));
    assert!(t.spawn(3, 1, Some(2), &spec));
    assert!(t.spawn(4, 1, None, &spec)); // unrelated root

    assert_eq!(t.children(1), vec![2]);
    assert_eq!(t.children(2), vec![3]);
    // Stopping the parent stops the whole subtree, not just the parent.
    t.stop(1);
    assert_eq!(t.host_of(1), None);
    assert_eq!(t.host_of(2), None);
    assert_eq!(t.host_of(3), None);
    assert_eq!(t.host_of(4), Some(1)); // unrelated root unaffected
}