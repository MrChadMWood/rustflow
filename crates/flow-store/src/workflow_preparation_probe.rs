//! One-shot, connection/command-scoped test meter consumption before plan building.
use super::*;
use std::cell::RefCell;

struct Probe {
    connection: usize,
    command: String,
    reached: Option<usize>,
    refused_charge: Option<usize>,
}

thread_local! {
    static PROBE: RefCell<Option<Probe>> = const { RefCell::new(None) };
}

pub(crate) struct Guard {
    connection: usize,
    command: String,
}

impl Guard {
    pub(crate) fn report(&self) -> Option<(usize, usize)> {
        PROBE.with(|probe| {
            let probe = probe.borrow();
            let probe = probe.as_ref()?;
            if probe.connection != self.connection || probe.command != self.command {
                return None;
            }
            Some((probe.reached?, probe.refused_charge?))
        })
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        PROBE.with(|probe| {
            let mut probe = probe.borrow_mut();
            if probe.as_ref().is_some_and(|probe| {
                probe.connection == self.connection && probe.command == self.command
            }) {
                *probe = None;
            }
        });
    }
}

pub(crate) fn arm(c: &Connection, command: &str) -> Guard {
    let connection = std::ptr::from_ref(c) as usize;
    PROBE.with(|probe| {
        let mut probe = probe.borrow_mut();
        assert!(probe.is_none(), "preparation probe already armed");
        *probe = Some(Probe {
            connection,
            command: command.into(),
            reached: None,
            refused_charge: None,
        });
    });
    Guard {
        connection,
        command: command.into(),
    }
}

pub(crate) fn exhaust_at_plan(c: &Connection, command: &Value) -> Result<(), Error> {
    PROBE.with(|probe| {
        let mut probe = probe.borrow_mut();
        let Some(probe) = probe.as_mut() else {
            return Ok(());
        };
        if probe.connection != std::ptr::from_ref(c) as usize
            || command["command_id"].as_str() != Some(&probe.command)
            || probe.reached.is_some()
        {
            return Ok(());
        }
        let remaining = read_operation::remaining_work(c);
        // Consume legal work; do not manufacture an error or bypass a guard.
        // The next real planner charge must produce the observed refusal.
        read_operation::step(c, remaining)?;
        probe.reached = Some(remaining);
        Ok(())
    })
}

pub(crate) fn observe_charge(
    c: &Connection,
    command: &Value,
    amount: usize,
    result: &Result<(), Error>,
) {
    PROBE.with(|probe| {
        let mut probe = probe.borrow_mut();
        if let Some(probe) = probe.as_mut()
            && probe.connection == std::ptr::from_ref(c) as usize
            && command["command_id"].as_str() == Some(&probe.command)
            && probe.reached.is_some()
            && amount > 0
            && *result == Err(Error("RESOURCE_LIMIT"))
        {
            probe.refused_charge = Some(amount);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preparation_probe_is_scoped_one_shot_and_cleared_on_drop() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let first = Connection::open_in_memory().unwrap();
        let other = Connection::open_in_memory().unwrap();
        let operation =
            read_operation::Operation::begin(&first, &p, std::time::Instant::now()).unwrap();
        let other_operation =
            read_operation::Operation::begin(&other, &p, std::time::Instant::now()).unwrap();
        let wanted = object!({"command_id":"wanted"});
        let different = object!({"command_id":"different"});
        let first_before = read_operation::remaining_work(&first);
        let other_before = read_operation::remaining_work(&other);
        let guard = arm(&first, "wanted");
        exhaust_at_plan(&other, &wanted).unwrap();
        exhaust_at_plan(&first, &different).unwrap();
        assert_eq!(guard.report(), None);
        assert_eq!(read_operation::remaining_work(&first), first_before);
        assert_eq!(read_operation::remaining_work(&other), other_before);
        drop(guard);
        exhaust_at_plan(&first, &wanted).unwrap();
        assert_eq!(read_operation::remaining_work(&first), first_before);
        let guard = arm(&first, "wanted");
        exhaust_at_plan(&first, &wanted).unwrap();
        assert_eq!(read_operation::remaining_work(&first), 0);
        let refused = read_operation::step(&first, 1);
        observe_charge(&first, &wanted, 1, &refused);
        assert_eq!(guard.report(), Some((first_before, 1)));
        exhaust_at_plan(&first, &wanted).unwrap();
        assert_eq!(guard.report(), Some((first_before, 1)));
        assert_eq!(
            operation.finish(&first, refused),
            Err(Error("RESOURCE_LIMIT"))
        );
        other_operation.finish(&other, Ok(())).unwrap();
        drop(guard);
        drop(arm(&first, "wanted"));
    }
}
