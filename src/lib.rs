//! Director-side binding between the committed placement view and a stable
//! actor proxy. Only install after the destination has acquired the storage fence.
use atto_replication::Directory;
use atto_transport::proxy::{Failure, Identity, Proxy};
use atto_wire::Kind;
use std::net::SocketAddr;

pub mod remote;

pub struct Binding {
    actor: u64,
    proxy: Proxy,
}
impl Binding {
    pub fn new(actor: u64, sender: u64, identity: Identity) -> Self {
        Self {
            actor,
            proxy: Proxy::new(actor, sender, identity),
        }
    }
    pub fn refresh(
        &mut self,
        directory: &Directory,
        ready_owner: u64,
        ready_inc: u64,
        addresses: Vec<(SocketAddr, String)>,
    ) -> bool {
        let Some((node, inc, epoch)) = directory.lookup(self.actor) else {
            return false;
        };
        node == ready_owner && inc == ready_inc && self.proxy.install(epoch, inc, addresses)
    }
    pub fn send(&mut self, schema: u64, delivery: u64, payload: Vec<u8>) -> Result<Kind, Failure> {
        self.proxy.send(schema, delivery, payload)
    }
}
