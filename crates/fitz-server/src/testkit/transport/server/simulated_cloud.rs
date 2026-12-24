use super::TestServer;

impl TestServer {
    /// Start a broker on cloud storage that Midge simulates in `cache_path`.
    /// It uploads commits when one of them waits for the cloud, which can also
    /// be a commit that the broker makes on its own.
    ///
    /// # Errors
    ///
    /// Returns an error if storage, runtime, or listeners cannot be initialized.
    pub async fn start_with_simulated_cloud(
        cache_path: impl Into<String>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        Self::start_with_storage(crate::api::storage_runtime::simulated_cloud::storage_mode(
            cache_path.into(),
        ))
        .await
    }
}
