use std::num::NonZeroU64;
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

pub(super) const ENV_STORAGE_WRITER_GENERATION: &str = "FITZ_STORAGE_WRITER_GENERATION";
pub(super) const ENV_STORAGE_WRITER_DRAIN_GRACE_MS: &str = "FITZ_STORAGE_WRITER_DRAIN_GRACE_MS";
const WRITER_STATE_EVENT_CAPACITY: usize = 4;

#[derive(Debug, Clone)]
pub(crate) struct StorageWriterHandoff {
    generation: NonZeroU64,
    transaction_drain_grace: Option<Duration>,
    state_sender: mpsc::SyncSender<cntryl_midge::WriterStateChange>,
    state_receiver: Arc<Mutex<mpsc::Receiver<cntryl_midge::WriterStateChange>>>,
}

impl StorageWriterHandoff {
    pub(super) fn new(generation: NonZeroU64, transaction_drain_grace: Option<Duration>) -> Self {
        let (state_sender, state_receiver) = mpsc::sync_channel(WRITER_STATE_EVENT_CAPACITY);
        Self {
            generation,
            transaction_drain_grace,
            state_sender,
            state_receiver: Arc::new(Mutex::new(state_receiver)),
        }
    }

    pub(super) fn from_env() -> Result<Option<Self>, String> {
        let generation = optional_env(ENV_STORAGE_WRITER_GENERATION)?;
        let drain_grace_ms = optional_env(ENV_STORAGE_WRITER_DRAIN_GRACE_MS)?;
        match (generation, drain_grace_ms) {
            (None, None) => Ok(None),
            (None, Some(_)) => Err(format!(
                "{ENV_STORAGE_WRITER_DRAIN_GRACE_MS} requires {ENV_STORAGE_WRITER_GENERATION}"
            )),
            (Some(generation), drain_grace_ms) => {
                let generation = generation
                    .parse::<u64>()
                    .ok()
                    .and_then(NonZeroU64::new)
                    .ok_or_else(|| {
                        format!(
                            "{ENV_STORAGE_WRITER_GENERATION} must be a positive unsigned integer"
                        )
                    })?;
                let transaction_drain_grace = drain_grace_ms
                    .map(|value| {
                        value.parse::<u64>().map(Duration::from_millis).map_err(|_| {
                            format!(
                                "{ENV_STORAGE_WRITER_DRAIN_GRACE_MS} must be an unsigned millisecond count"
                            )
                        })
                    })
                    .transpose()?;
                Ok(Some(Self::new(generation, transaction_drain_grace)))
            }
        }
    }

    pub(super) fn midge_config(&self) -> cntryl_midge::WriterHandoffConfig {
        let config = cntryl_midge::WriterHandoffConfig::new(self.generation.get());
        let config = match self.transaction_drain_grace {
            Some(grace) => config.transaction_drain_grace(grace),
            None => config,
        };
        config.state_observer(self.state_sender.clone())
    }

    #[cfg(test)]
    pub(super) fn generation(&self) -> NonZeroU64 {
        self.generation
    }

    #[cfg(test)]
    pub(super) fn transaction_drain_grace(&self) -> Option<Duration> {
        self.transaction_drain_grace
    }

    pub(super) fn state_receiver(
        &self,
    ) -> Arc<Mutex<mpsc::Receiver<cntryl_midge::WriterStateChange>>> {
        Arc::clone(&self.state_receiver)
    }

    pub(super) fn configured_generation(&self) -> u64 {
        self.generation.get()
    }
}

fn optional_env(key: &str) -> Result<Option<String>, String> {
    match crate::process_env::var_os(key) {
        None => Ok(None),
        Some(value) => {
            let value = value
                .into_string()
                .map_err(|_| format!("{key} must be valid UTF-8"))?;
            let value = value.trim();
            if value.is_empty() {
                return Err(format!("{key} must not be empty when set"));
            }
            Ok(Some(value.to_owned()))
        }
    }
}
