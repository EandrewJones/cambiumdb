//! Cross-instance L1 cache invalidation via Redis pub/sub.
//!
//! Each service instance subscribes to a shared Redis channel. When content is
//! written or deleted, the writing instance publishes the affected path. All
//! other instances receive the message and evict the path from their local L1
//! cache, keeping the in-process caches coherent without waiting for TTL expiry.

use redis::aio::ConnectionManager;
use redis::AsyncCommands;

/// Redis pub/sub channel for cross-instance L1 cache invalidation.
const INVALIDATION_CHANNEL: &str = "gfs:invalidate";

/// Distributed cache invalidation via Redis pub/sub.
///
/// Keeps L1 caches consistent across multiple service instances by publishing
/// invalidation events when content is written or deleted. Sticky sessions on
/// the upstream LB reduce the frequency of cross-instance staleness, but cache
/// sync handles the remaining cases like writes that affect other users' cached data.
pub struct CacheSync {
    conn: ConnectionManager,
}

impl CacheSync {
    pub fn new(conn: ConnectionManager) -> Self {
        Self { conn }
    }

    /// Publish a cache invalidation event. Best-effort — errors are logged, not propagated.
    pub async fn publish(&self, instance_id: &str, path: &str) {
        let message = format!("{instance_id}:{path}");
        let result: Result<(), redis::RedisError> = self
            .conn
            .clone()
            .publish(INVALIDATION_CHANNEL, &message)
            .await;

        if let Err(e) = result {
            tracing::warn!(path, error = %e, "failed to publish invalidation");
        }
    }

    /// Create a Redis pub/sub subscriber for invalidation events.
    /// Returns a receiver that yields (instance_id, path) tuples.
    ///
    /// This uses a separate Redis connection since pub/sub requires a dedicated connection.
    pub async fn subscribe(
        redis_url: &str,
    ) -> Result<tokio::sync::mpsc::Receiver<(String, String)>, redis::RedisError> {
        let client = redis::Client::open(redis_url)?;
        let mut pubsub = client.get_async_pubsub().await?;
        pubsub.subscribe(INVALIDATION_CHANNEL).await?;

        let (tx, rx) = tokio::sync::mpsc::channel(256);

        tokio::spawn(async move {
            use futures::StreamExt;
            let mut stream = pubsub.on_message();

            loop {
                match stream.next().await {
                    Some(msg) => {
                        if let Ok(payload) = msg.get_payload::<String>() {
                            if let Some((id, path)) = payload.split_once(':') {
                                if tx.send((id.to_string(), path.to_string())).await.is_err() {
                                    tracing::info!(
                                        "invalidation receiver dropped, stopping subscriber"
                                    );
                                    return;
                                }
                            }
                        }
                    }
                    None => {
                        tracing::warn!("pub/sub stream ended, subscriber stopping");
                        return;
                    }
                }
            }
        });

        Ok(rx)
    }
}
