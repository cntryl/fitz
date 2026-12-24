use super::TestServer;

impl TestServer {
    /// Start a broker on local storage with a storage memory budget, or the
    /// broker's default one.
    ///
    /// # Errors
    /// Returns an error if storage, runtime, or listeners cannot be initialized.
    pub async fn start_with_local_storage_and_memory_budget(
        db_path: impl Into<String>,
        memory_budget_bytes: Option<usize>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        Self::start_with_options_and_message_limit(
            false,
            None,
            crate::boot::runtime::StorageMode::LocalDisk {
                db_path: db_path.into(),
            },
            false,
            crate::domains::stream::StreamStorageLayout::default(),
            Vec::new(),
            vec![1],
            super::default_test_route_family_mappings(),
            16_777_216.into(),
            crate::domains::queue::retention::QueueRetention::default(),
            None,
            memory_budget_bytes,
        )
        .await
    }
}
