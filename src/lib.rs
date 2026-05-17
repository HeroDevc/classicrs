use std::{io::{Read, Write}, sync::{Arc, atomic::AtomicBool}};

use dashmap::{DashMap, DashSet};
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use sqlx::{Executor, Pool, Row, Sqlite, SqlitePool, sqlite::SqliteConnectOptions, types::chrono};
use tokio::{net::{tcp::OwnedWriteHalf}, sync::{Mutex}};

use crate::{world::World};

pub mod blocks;
pub mod packets;
pub mod world;
pub mod connection;

#[derive(Debug, Clone)]
pub struct ReturnedData {
    pub username: Option<String>,
    pub entity_id: Option<i8>,
    pub bytes_to_drain: usize
}

#[derive(Debug, Clone)]
pub struct PlayerData {
    pub stream: Arc<Mutex<OwnedWriteHalf>>,
    pub entity_id: i8,
    pub username: String,
    pub coordinates: Arc<Mutex<(i16, i16, i16)>>,
    pub yaw_pitch: Arc<Mutex<(u8, u8)>>,
    pub spawned_in: Arc<AtomicBool>
}

#[derive(Debug, Clone)]
pub struct ServerState {
    pub players: Arc<DashMap<i8, PlayerData>>,
    pub world: World,
    pub opped_players: Arc<DashSet<String>>,
    pub banned_players: Arc<DashSet<String>>,
    pub server_name: String,
    pub server_motd: String,
    pub database: ServerDatabase
}

#[derive(Debug, Clone)]
pub struct ServerDatabase {
    pub world_db: Arc<Mutex<Option<Pool<Sqlite>>>>
}

impl ServerDatabase {
    pub async fn connect_sqlite(&self) {
        let db_path = format!("./world.db");
        let option = SqliteConnectOptions::new().filename(db_path).create_if_missing(true);
        let conn = SqlitePool::connect_with(option).await;

        match conn {
            Ok(v) => {
                let _ = v.execute("CREATE TABLE IF NOT EXISTS world (data BLOB NOT NULL, save_time DATETIME NOT NULL)").await;

                *self.world_db.lock().await = Some(v);
            },
            Err(e) => {
                println!("Failed to connect to sqlite pool: {}", e);
            }
        }
    }

    pub async fn disconnect(&self) {
        match self.world_db.lock().await.clone() {
            Some(v) => {
                v.close().await;
            },
            None => {}
        }
    }

    pub async fn get_world(&self) -> Option<Vec<u8>> {
        match self.world_db.lock().await.clone() {
            Some(pool) => {
                let res = sqlx::query("SELECT * FROM world LIMIT 1")
                    .fetch_one(&pool)
                    .await;

                match res {
                    Ok(v) => {
                        let blob: Vec<u8> = v.get("data");

                        let mut decoder = GzDecoder::new(&blob[..]);
                        let mut decompressed_world = Vec::new();
                        let _ = decoder.read_to_end(&mut decompressed_world);

                        Some(decompressed_world)
                    },
                    Err(e) => {
                        println!("{}", e);

                        None
                    }
                }
            },
            None => None
        }
    }

    pub async fn save_world(&self, world: Vec<u8>) {
        match self.world_db.lock().await.clone() {
            Some(pool) => {
                let _ = sqlx::query("DELETE FROM world")
                    .execute(&pool)
                    .await;

                let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
                encoder.write_all(&world).unwrap();
                let compressed_world = encoder.finish().unwrap();

                let res = sqlx::query("INSERT INTO world (data, save_time) VALUES (?1, ?2)")
                    .bind(compressed_world)
                    .bind(chrono::Local::now())
                    .execute(&pool)
                    .await;

                match res {
                    Ok(_v) => {},
                    Err(e) => {
                        println!("{}", e);
                    }
                }
            },
            None => {

            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct ServerProperties {
    pub address: String,
    pub port: i16,
    pub width: i32,
    pub height: i32,
    pub server_name: String,
    pub server_motd: String,
    pub save_interval: i32
}

#[derive(Debug)]
pub enum WorldEvent {
    PlayerJoined {
        entity_id: i8
    },
    PlayerLeft {
        entity_id: i8
    },
    BlockUpdate {
        x: i16,
        y: i16,
        z: i16,
        mode: u8,
        block_type: u8
    },
    ChatMessage {
        entity_id: i8,
        message: String
    },
    PlayerMove {
        entity_id: i8,
        x: i16,
        y: i16,
        z: i16,
        yaw: u8,
        pitch: u8
    }
}