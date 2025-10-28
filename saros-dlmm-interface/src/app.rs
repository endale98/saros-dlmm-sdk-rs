use std::{collections::HashMap, sync::Arc, time::Duration};

use anyhow::{Ok, Result};
use mpl_token_metadata::accounts::Metadata;
use solana_client::rpc_client::RpcClient;
use solana_sdk::pubkey::Pubkey;
use tokio::task;
use tokio::{sync::RwLock, time::Instant};

use crate::dlmm::DLMMClient;
use crate::state::{MintAccount, PairAccount, PoolState, State};

#[derive(Clone)]
pub struct CachedPool {
    pub data: serde_json::Value,
    pub timestamp: Instant,
}

#[derive(Clone)]
pub struct TTLConfig {
    pub pool_ttl: Duration,
    pub token_ttl: Duration,
    pub bin_ttl: Duration,
}

#[derive(Clone)]
pub struct AppConfig {
    pub rpc_url: String,
    pub cache_ttl: TTLConfig,
}

impl Default for AppConfig {
    fn default() -> Self {
        AppConfig {
            rpc_url: "https://api.mainnet-beta.solana.com".to_string(),
            cache_ttl: TTLConfig {
                pool_ttl: Duration::from_secs(60),
                token_ttl: Duration::from_secs(3600),
                bin_ttl: Duration::from_secs(10),
            },
        }
    }
}

#[derive(Clone)]
pub struct CacheToken<T> {
    pub metadata: T,
    pub decimals: u8,
}

#[derive(Clone)]
pub struct Cached<T> {
    pub value: Arc<T>,
    pub last_updated: Instant,
}

impl<T> Cached<T> {
    pub fn new(value: T) -> Self {
        Self {
            value: Arc::new(value),
            last_updated: Instant::now(),
        }
    }

    pub fn is_expired(&self, ttl: Duration) -> bool {
        self.last_updated.elapsed() > ttl
    }
}

/// The minimal application context
#[derive(Clone)]
pub struct AppContext {
    pub config: AppConfig,
    pub rpc_client: Arc<RpcClient>,
    pub pair_accounts: Arc<RwLock<HashMap<Pubkey, Cached<PairAccount>>>>,
    pub pool_states: Arc<RwLock<HashMap<Pubkey, Cached<Option<PoolState>>>>>,
    pub mint_accounts: Arc<RwLock<HashMap<Pubkey, Cached<MintAccount>>>>,
    pub token_meta_cache: Arc<RwLock<HashMap<Pubkey, CacheToken<Metadata>>>>,
}

impl AppContext {
    pub fn new(config: AppConfig) -> Self {
        let rpc_client = Arc::new(RpcClient::new(config.rpc_url.clone()));
        AppContext {
            config,
            rpc_client,
            pair_accounts: Arc::new(RwLock::new(HashMap::new())),
            pool_states: Arc::new(RwLock::new(HashMap::new())),
            mint_accounts: Arc::new(RwLock::new(HashMap::new())),
            token_meta_cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn get_or_spawn_client(&self, pool_key: Pubkey) -> Result<Arc<DLMMClient>> {
        let ttl = self.config.cache_ttl.clone();
        let mut cached_pools = self.pair_accounts.write().await;
        let mut cached_states = self.pool_states.write().await;
        let mut cached_mints = self.mint_accounts.write().await;

        if let Some(cached) = cached_pools.get(&pool_key) {
            if !cached.is_expired(ttl.pool_ttl) {
                let pair_account = cached.value.as_ref().clone();

                Arc::new(DLMMClient::new_from_pair(pair_account)?);
            } else {
                // ⚡ cleanup lazy
                cached_pools.remove(&pool_key);
                cached_states.remove(&pool_key);
            }
        }

        let pair_account = State::generate_pair_account(self.rpc_client.clone(), pool_key).await?;
        cached_pools.insert(pool_key, Cached::new(pair_account.clone()));

        let state =
            State::generate_state_async(self.rpc_client.clone(), pair_account.clone()).await;

        cached_states.insert(pool_key, Cached::new(state.pool_state));

        for mint_account in state.mint_accounts.iter() {
            if cached_mints.contains_key(&mint_account.key) {
                if let Some(cached) = cached_mints.get(&mint_account.key) {
                    if !cached.is_expired(ttl.token_ttl) {
                        continue;
                    } else {
                        // ⚡ cleanup lazy
                        cached_mints.remove(&mint_account.key);
                    }
                }
            }
            cached_mints.insert(mint_account.key, Cached::new(mint_account.clone()));
        }

        let client = Arc::new(DLMMClient::new_from_pair(pair_account.clone())?);

        Ok(client)
    }

    // pub async fn fetch_pool_and_bins(
    //     &self,
    //     client: &Arc<DLMMClient>,
    // ) -> anyhow::Result<(PoolState, Vec<Bin>)> {
    //     let dlmm_client = self.get_or_spawn_client(*client.key()).await;
    //     // let account_keys = dlmm_client.get_accounts_to_update();
    //     // let pair_state = self.rpc_client.get

    //     // let (pool, bins) = dlmm_client.update(&combined_data)?;

    //     Ok((pool, bins))
    // }

    // pub fn get_accounts_data(&self, account_keys: Vec<Pubkey>) -> Option<Vec<u8>> {
    //     let accounts = self
    //         .rpc_client
    //         .get_multiple_accounts(&account_keys)
    //         .expect("Failed to get multiple accounts");

    //     let mut combined_data = Vec::new();
    //     for account in accounts {
    //         if let Some(acc) = account {
    //             combined_data.extend_from_slice(&acc.data);
    //         } else {
    //             return None; // If any account is missing, return None
    //         }
    //     }
    //     Some(combined_data)
    // }

    // Refresh pool data if expired or flagged for update
    // pub async fn maybe_refresh(&self, dlmm_client: &Arc<DLMMClient>) -> anyhow::Result<()> {
    //     let mut last = dlmm_client.last_updateds.write().await;
    //     let need_update = *dlmm_client.need_update.read().await;
    //     if !need_update && last.elapsed() < self.config.cache_ttl.pool_ttl {
    //         return Ok(());
    //     }

    //     // 🔥 Delegate fetch về AppContext
    //     let (pool, bins) = self.fetch_pool_and_bins(dlmm_client).await?;

    //     *self.pool_state.write().await = Some(pool);
    //     *self.bins.write().await = bins;
    //     *last = Instant::now();
    //     *self.need_update.write().await = false;

    //     Ok(())
    // }

    pub fn get_token_metadata(&self, mint: &Pubkey) -> Result<Option<Metadata>> {
        let (metadata_pda, _) = Pubkey::find_program_address(
            &[b"metadata", mpl_token_metadata::ID.as_ref(), mint.as_ref()],
            &mpl_token_metadata::ID,
        );

        let account = self.rpc_client.get_account_data(&metadata_pda)?;

        let metadata = Metadata::safe_deserialize(&mut &account[..])?;
        Ok(Some(Metadata {
            name: metadata.name,
            symbol: metadata.symbol,
            uri: metadata.uri,
            key: metadata.key,
            update_authority: metadata.update_authority,
            mint: metadata.mint,
            seller_fee_basis_points: metadata.seller_fee_basis_points,
            creators: metadata.creators,
            primary_sale_happened: metadata.primary_sale_happened,
            is_mutable: metadata.is_mutable,
            edition_nonce: metadata.edition_nonce,
            token_standard: metadata.token_standard,
            collection: metadata.collection,
            uses: metadata.uses,
            collection_details: metadata.collection_details,
            programmable_config: metadata.programmable_config,
        }))
    }
}
