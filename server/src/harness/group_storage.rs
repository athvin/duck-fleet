use super::*;
use crate::compute_groups::{self as groups, Admission, Member};

pub(super) fn check(db: &mut Client, alice: &authz::Actor, bob: &authz::Actor) -> Result<()> {
    let placement = Placement {
        mode: Mode::Isolated,
        resources: Resources::default(),
        pool: None,
        authority: Default::default(),
    };
    let invocation = Uuid::new_v4();
    let generation = Uuid::parse_str(&api(groups::declare(
        db, alice, invocation, "tests", &placement,
    ))?)?;
    anyhow::ensure!(
        api(groups::declare(db, alice, invocation, "tests", &placement))? == generation.to_string()
    );
    let mut bigger = placement.clone();
    bigger.resources.cpu += 1;
    anyhow::ensure!(groups::declare(db, alice, invocation, "tests", &bigger).is_err());
    anyhow::ensure!(groups::update_lease(db, bob, generation, false).is_err());
    let mut member = Member {
        generation,
        invocation,
        group: "tests".into(),
        model: "test.one".into(),
    };
    let first = Uuid::new_v4();
    let second = Uuid::new_v4();
    let session = Uuid::new_v4();
    let mut tx = db.transaction()?;
    let admission = api(groups::admit(
        &mut tx, alice, &member, &placement, first, "{}",
    ))?;
    let Admission::Start(pod) = admission else {
        anyhow::bail!("first member must start a pod")
    };
    api(groups::opened(&mut tx, first, session))?;
    tx.commit()?;
    let mut tx = db.transaction()?;
    anyhow::ensure!(matches!(
        api(groups::admit(
            &mut tx, alice, &member, &placement, second, "{}"
        ))?,
        Admission::Busy
    ));
    tx.commit()?;
    anyhow::ensure!(api(groups::closed(db, session))?);
    api(groups::update_lease(db, alice, generation, false))?;
    member.model = "test.two".into();
    let mut tx = db.transaction()?;
    anyhow::ensure!(
        matches!(api(groups::admit(&mut tx,alice,&member,&placement,second,r#"{"team":"data"}"#))?,Admission::Reuse(other) if other==pod)
    );
    let next = Uuid::new_v4();
    api(groups::opened(&mut tx, second, next))?;
    tx.commit()?;
    // A replayed close for the previous member must not release its successor.
    api(groups::closed(db, session))?;
    anyhow::ensure!(api(groups::live_session(db, next))?);
    api(groups::update_lease(db, alice, generation, true))?;
    anyhow::ensure!(!api(groups::live_session(db, next))?);
    anyhow::ensure!(groups::update_lease(db, alice, generation, false).is_err());
    let fresh = api(groups::declare(db, alice, invocation, "tests", &placement))?;
    anyhow::ensure!(fresh != generation.to_string());
    let fresh = Uuid::parse_str(&fresh)?;
    db.execute("UPDATE compute_groups SET expires_at=clock_timestamp()-interval '1 second' WHERE generation=$1",&[&fresh.to_string()])?;
    api(groups::expired(db))?;
    anyhow::ensure!(groups::update_lease(db, alice, fresh, false).is_err());
    Ok(())
}
