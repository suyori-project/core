//! Transactional rotation of single-use OAuth grants across replicas.

use sqlx::{Postgres, Transaction};

use super::{DataStore, StoredTrackerLink};

pub(crate) struct Rotation(Transaction<'static, Postgres>);

impl DataStore {
    /// The renewal lease normally serializes dispatch. Also lock the exact
    /// encrypted grant to exclude unlink, reconnect and replica handover.
    pub(crate) async fn lock_grant(&self, link: &StoredTrackerLink) -> Result<Rotation, String> {
        let pool = self
            .pg_pool()
            .ok_or("credential renewal requires PostgreSQL")?;
        let mut tx = pool
            .begin()
            .await
            .map_err(|_| "cannot begin grant renewal")?;
        sqlx::query(
            "SELECT l.profile_id FROM profile_tracker_links l
             JOIN profiles p ON p.profile_id=l.profile_id JOIN users u ON u.user_id=p.user_id
             WHERE l.profile_id=$1 AND l.plugin_id=$2 AND l.aead_nonce=$3 AND u.active
             FOR UPDATE OF l",
        )
        .bind(link.profile_id)
        .bind(&link.plugin_id)
        .bind(&link.aead_nonce)
        .fetch_one(&mut *tx)
        .await
        .map_err(|_| "tracker grant changed")?;
        Ok(Rotation(tx))
    }
}

impl Rotation {
    pub(crate) async fn commit(
        mut self,
        link: &mut StoredTrackerLink,
        ciphertext: Vec<u8>,
        nonce: Vec<u8>,
    ) -> Result<(), String> {
        sqlx::query(
            "UPDATE profile_tracker_links SET encrypted_tokens_aead=$4, aead_nonce=$5, updated_at=NOW()
             WHERE profile_id=$1 AND plugin_id=$2 AND aead_nonce=$3 RETURNING profile_id",
        )
        .bind(link.profile_id)
        .bind(&link.plugin_id)
        .bind(&link.aead_nonce)
        .bind(&ciphertext)
        .bind(&nonce)
        .fetch_one(&mut *self.0)
        .await
        .map_err(|_| "cannot store rotated credentials")?;
        self.0
            .commit()
            .await
            .map_err(|_| "cannot commit rotated credentials")?;
        link.encrypted_tokens_aead = ciphertext;
        link.aead_nonce = nonce;
        Ok(())
    }
}
