//! What the `fitz` program was asked to do.

const USAGE: &str = "\
usage:
  fitz                             start the broker
  fitz repair-schedules            list the Schedule definitions that keep the broker from starting
  fitz repair-schedules --apply    remove those definitions";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command {
    RunBroker,
    /// Look for damaged Schedule definitions, and remove them if `apply` is set.
    RepairSchedules {
        apply: bool,
    },
}

impl Command {
    /// Parse the arguments after the program name.
    ///
    /// # Errors
    ///
    /// Returns the usage for anything else. A misspelled command must not start
    /// a second broker, which could take over the storage of the running one.
    pub fn parse(arguments: impl IntoIterator<Item = String>) -> Result<Self, String> {
        let arguments: Vec<_> = arguments.into_iter().collect();
        let arguments: Vec<_> = arguments.iter().map(String::as_str).collect();
        match arguments.as_slice() {
            [] => Ok(Self::RunBroker),
            ["repair-schedules"] => Ok(Self::RepairSchedules { apply: false }),
            ["repair-schedules", "--apply"] => Ok(Self::RepairSchedules { apply: true }),
            other => Err(format!("unknown arguments: {}\n{USAGE}", other.join(" "))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Command;

    fn parse(arguments: &[&str]) -> Result<Command, String> {
        Command::parse(arguments.iter().map(ToString::to_string))
    }

    #[test]
    fn should_run_the_broker_without_arguments() {
        // Arrange
        let arguments = [];

        // Act
        let command = parse(&arguments);

        // Assert
        assert_eq!(command, Ok(Command::RunBroker));
    }

    #[test]
    fn should_repair_only_when_asked_to_apply() {
        // Arrange
        let look = ["repair-schedules"];
        let apply = ["repair-schedules", "--apply"];

        // Act
        let commands = [parse(&look), parse(&apply)];

        // Assert
        let expected = [false, true].map(|apply| Ok(Command::RepairSchedules { apply }));
        assert_eq!(commands, expected);
    }

    #[test]
    fn should_reject_arguments_it_does_not_know() {
        // Arrange
        let unknown: [&[&str]; 4] = [
            &["repair-schedule"],
            &["repair-schedules", "--aply"],
            &["repair-schedules", "--apply", "now"],
            &["--help"],
        ];

        // Act
        let results = unknown.map(parse);

        // Assert
        for result in results {
            assert!(result.is_err_and(|error| error.contains("usage:")));
        }
    }
}
