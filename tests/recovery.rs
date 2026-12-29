fn credentials() -> (Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>) {
    use rcgen::*;
    let mut p = CertificateParams::default();
    p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let root = KeyPair::generate().unwrap();
    let ca = p.self_signed(&root).unwrap();
    let leaf = |name: &str| {
        let k = KeyPair::generate().unwrap();
        let mut p = CertificateParams::new(vec![name.to_string()]).unwrap();
        p.distinguished_name.push(DnType::CommonName, name);
        let cert = p.signed_by(&k, &ca, &root).unwrap();
        (cert.der().to_vec(), k.serialize_der())
    };
    let (s, sk) = leaf("localhost");
    let (c, ck) = leaf("client.local");
    (ca.der().to_vec(), s, sk, c, ck)
}

use atto_consensus::{Result, Voter};
use atto_deploy::launch;
use atto_replication::{grant, Directory};
use atto_theatre::Binding;
use atto_transport::proxy::{Failure, Identity};
use atto_wire::Kind;
use std::fs;
fn pump(group: &mut [Voter]) -> Result<()> {
    for _ in 0..128 {
        let mut traffic = vec![];
        for voter in group.iter_mut() {
            traffic.extend(voter.flush()?);
        }
        if traffic.is_empty() {
            return Ok(());
        }
        for m in traffic {
            group[m.to as usize - 1].step(m.from, m)?;
        }
    }
    Err("replication failed to settle".into())
}
#[test]
fn original_proxy_survives_replacement() -> Result<()> {
    let d = tempfile::tempdir()?;
    let dir = d.path();
    let (ca, s, sk, c, ck) = credentials();
    for (name, b) in [
        ("ca", &ca),
        ("server", &s),
        ("key", &sk),
        ("allowed", &c),
        ("client", &c),
        ("client-key", &ck),
    ] {
        fs::write(dir.join(format!("{name}.der")), b)?;
    }
    let mut group = (1..=5)
        .map(|i| Voter::open(i, &dir.join(format!("raft-{i}"))))
        .collect::<Result<Vec<_>>>()?;
    group[0].campaign()?;
    pump(&mut group)?;
    let mut view = Directory::default();
    let mut proxy = Binding::new(
        3,
        2,
        Identity {
            ca,
            leaf: c,
            key: ck,
        },
    );
    let mut place = |node, inc| {
        grant(&mut group[0], 3, node, inc)?;
        pump(&mut group)?;
        view.catch_up(&group[4])?;
        let (owner, instance, epoch) = view.lookup(3).unwrap();
        assert_eq!((owner, instance), (node, inc));
        let p = launch(
            dir,
            [
                "owner",
                &epoch.to_string(),
                &instance.to_string(),
                "actor.db",
            ],
        );
        Ok::<_, Box<dyn std::error::Error>>((p, view.clone()))
    };
    let (first, old) = place(1, 11)?;
    let a = launch(dir, ["relay", &first.1.to_string(), "localhost", "."]);
    let b = launch(dir, ["relay", &first.1.to_string(), "localhost", "."]);
    let routes = vec![(a.1, "localhost".into()), (b.1, "localhost".into())];
    assert!(!proxy.refresh(&old, 2, 11, routes.clone()));
    assert!(proxy.refresh(&old, 1, 11, routes.clone()));
    let send = |p: &mut Binding, id: u64| p.send(1, id, id.to_be_bytes().to_vec());
    assert_eq!(send(&mut proxy, 1), Ok(Kind::Processed));
    assert_eq!(send(&mut proxy, 2), Ok(Kind::Processed));
    drop(a);
    assert_eq!(send(&mut proxy, 3), Err(Failure::Uncertain));
    // Explicit retry of the same delivery, supported by durable deduplication.
    assert_eq!(send(&mut proxy, 3), Ok(Kind::Processed));
    drop(first);
    let (second, new) = place(2, 12)?;
    assert!(proxy.refresh(&new, 2, 12, vec![(second.1, "localhost".into())]));
    assert!(!proxy.refresh(&old, 1, 11, routes));
    assert_eq!(send(&mut proxy, 3), Ok(Kind::Processed));
    assert_eq!(send(&mut proxy, 4), Ok(Kind::Processed));
    drop(second);
    let (third, last) = place(3, 13)?;
    assert!(proxy.refresh(&last, 3, 13, vec![(third.1, "localhost".into())]));
    assert_eq!(send(&mut proxy, 5), Ok(Kind::Processed));
    drop(third);
    let log = atto_streams::Log::activate(&dir.join("actor.db"), last.index() + 1, 14)?;
    assert_eq!(log.total()?, 15);
    Ok(())
}
