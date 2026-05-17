use std::{sync::Arc};
use rand::{RngExt, rng};
use sqlx::types::chrono;
use tokio::{net::{tcp::OwnedWriteHalf}, sync::{Mutex, mpsc::{Sender}}};

use crate::{PlayerData, ReturnedData, ServerState, WorldEvent, packets};

pub async fn parse_data(
    data: Vec<u8>,
    stream2: Arc<Mutex<OwnedWriteHalf>>,
    mut state: ServerState,
    connection_username: String,
    current_entity_id: i8,
    main_tx: &Sender<WorldEvent>
) -> ReturnedData {
    if data.len() == 0 {
        return ReturnedData { bytes_to_drain: 0, username: None, entity_id: None }
    }

    let mut stream: tokio::sync::MutexGuard<'_, OwnedWriteHalf> = stream2.lock().await;

    match data[0] {
        // Player identification packet (0x00)
        0 => {
            if data.len() < 131 {
                return ReturnedData { bytes_to_drain: 0, username: None, entity_id: None }
            }

            let protocol_version = data[1];

            if protocol_version != 7 {
                packets::send_packet(packets::Packet::Disconnect(packets::DisconnectPacketS2C {
                    reason: String::from("Invalid protocol version!")
                }), &mut stream).await;
            }

            match String::from_utf8(data[2..=65].to_vec()) {
                Ok(username) => {
                    // let name = username.replace(" ", "") + &rand::rng().random_range(0..=999).to_string();
                    let name = username.replace(" ", "");

                    println!("[{}] {} tried logging in", chrono::Local::now().naive_local(), name);

                    if state.banned_players.contains(&name.to_lowercase()) {
                        packets::send_packet(packets::Packet::Disconnect(packets::DisconnectPacketS2C {
                            reason: String::from("You're banned!")
                        }), &mut stream).await;

                        return ReturnedData { bytes_to_drain: 131, username: None, entity_id: None }
                    }

                    let entity_id: i8 = {
                        let mut r_id = 0;

                        for id in 1..127 {
                            if state.players.contains_key(&id) {
                                continue;
                            }

                            r_id = id;
                            break;
                        }

                        r_id
                    };

                    if entity_id == 0 {
                        packets::send_packet(packets::Packet::Disconnect(packets::DisconnectPacketS2C {
                            reason: String::from("Out of player ids!")
                        }), &mut stream).await;

                        return ReturnedData { bytes_to_drain: 131, username: None, entity_id: None }
                    }

                    let existing_username_vec: Vec<bool> = {
                        state.players.iter()
                            .filter(|r| r.value().username == name)
                            .map(|_| true)
                            .collect()
                    };

                    if existing_username_vec.len() > 0 {
                        packets::send_packet(packets::Packet::Disconnect(packets::DisconnectPacketS2C {
                            reason: String::from("A player with that username is already logged in!")
                        }), &mut stream).await;

                        return ReturnedData { bytes_to_drain: 131, username: None, entity_id: None }
                    }

                    packets::send_packet(packets::Packet::ServerIdentification(packets::ServerIdentificationPacketS2C {
                        protocol_version: 7,
                        server_name: state.server_name,
                        server_motd: state.server_motd,
                        user_type: 0
                    }), &mut stream).await;

                    state.players.insert(entity_id, PlayerData {
                        stream: stream2.clone(),
                        entity_id: entity_id,
                        username: name.clone(),
                        coordinates: Arc::new(Mutex::new(((state.world.width / 2 * 32) as i16, 6 * 32, (state.world.width / 2 * 32) as i16))),
                        yaw_pitch: Arc::new(Mutex::new((0, 0))),
                        spawned_in: Arc::new(false.into())
                    });

                    packets::send_packet(packets::Packet::LevelInitialize, &mut stream).await;

                    let world_buffer = state.world.get_world();

                    let chunk_size = 1024;
                    let total_chunks = (world_buffer.len() + chunk_size - 1) / chunk_size;

                    for (i, chunk) in world_buffer.chunks(chunk_size).enumerate() {
                        if chunk.len() < chunk_size {
                            let mut packet = Vec::with_capacity(chunk_size);
                            packet.extend_from_slice(&chunk.to_vec());
                            packet.resize(packet.len() + (chunk_size - chunk.len()), 0x00);

                            let percent = ((i + 1) * 100 / total_chunks) as u8;

                            packets::send_packet(packets::Packet::LevelDataChunk(packets::LevelDataChunkPacketS2C {
                                chunk_len: chunk.len() as i16,
                                chunk_data: packet,
                                percent: percent
                            }), &mut stream).await;
                        } else {
                            let percent = ((i + 1) * 100 / total_chunks) as u8;

                            packets::send_packet(packets::Packet::LevelDataChunk(packets::LevelDataChunkPacketS2C {
                                chunk_len: chunk.len() as i16,
                                chunk_data: chunk.to_vec(),
                                percent: percent
                            }), &mut stream).await;
                        }
                    }

                    packets::send_packet(packets::Packet::LevelFinalize(packets::LevelFinalizePacketS2C {
                        world_size_x: state.world.width as i16,
                        world_size_y: state.world.height as i16,
                        world_size_z: state.world.width as i16
                    }), &mut stream).await;

                    packets::send_packet(packets::Packet::SpawnPlayer(packets::SpawnPlayerPacketS2C {
                        player_id: -1,
                        player_name: name.clone(),
                        x: (state.world.width / 2 * 32) as i16,
                        y: 6 * 32,
                        z: (state.world.width / 2 * 32) as i16,
                        yaw: 0,
                        pitch: 0
                    }), &mut stream).await;

                    // send other players to the player
                    let player_streams: Vec<(i8, String)> = state.players.iter()
                        .filter(|r| r.key().clone() != entity_id)
                        .map(|r| (r.key().clone(), r.value().username.clone())).collect();

                    for (id, p_name) in player_streams {
                        packets::send_packet(packets::Packet::SpawnPlayer(packets::SpawnPlayerPacketS2C {
                            player_id: id,
                            player_name: p_name,
                            x: (state.world.width / 2 * 32) as i16,
                            y: 6 * 32,
                            z: (state.world.width / 2 * 32) as i16,
                            yaw: 0,
                            pitch: 0
                        }), &mut stream).await;
                    }

                    {
                        match state.players.get(&entity_id) {
                            Some(v) => {
                                v.spawned_in.store(true, std::sync::atomic::Ordering::Relaxed);
                            },
                            None => {}
                        }
                    }

                    let request = WorldEvent::PlayerJoined { entity_id: entity_id };
                    let _ = main_tx.send(request).await;

                    return ReturnedData { bytes_to_drain: 131, username: Some(name), entity_id: Some(entity_id) }
                },
                Err(_e) => {
                    packets::send_packet(packets::Packet::Disconnect(packets::DisconnectPacketS2C {
                        reason: String::from("Failed to get username!")
                    }), &mut stream).await;
                }
            }

            // let verification_key = String::from_utf8(data[65..=129].to_vec());

            // println!("verification key: {:?}", verification_key);

            // let last_byte = data[130];

            // println!("last byte: {}", last_byte);

            return ReturnedData { bytes_to_drain: 131, username: None, entity_id: None }
        },
        // Set Block (0x05)
        5 => {
            if data.len() < 9 {
                return ReturnedData { bytes_to_drain: 0, username: None, entity_id: None }
            }

            let x = i16::from_be_bytes([data[1], data[2]]);
            let y = i16::from_be_bytes([data[3], data[4]]);
            let z = i16::from_be_bytes([data[5], data[6]]);
            let mode = data[7];
            let block_type = data[8];

            let request = WorldEvent::BlockUpdate { x, y, z, mode, block_type };
            let _ = main_tx.send(request).await;

            return ReturnedData { bytes_to_drain: 9, username: None, entity_id: None }
        },
        // Position and Orientation (0x08)
        8 => {
            if data.len() < 10 {
                return ReturnedData { bytes_to_drain: 0, username: None, entity_id: None }
            }

            // let _player_id = data[1];
            let x = i16::from_be_bytes([data[2], data[3]]);
            let y = i16::from_be_bytes([data[4], data[5]]);
            let z = i16::from_be_bytes([data[6], data[7]]);
            let yaw = data[8];
            let pitch = data[9];

            let changed_position: bool = match state.players.get(&current_entity_id) {
                Some(player) => {
                    let coords_lock = player.coordinates.lock().await;
                    let yaw_pitch_lock = player.yaw_pitch.lock().await;
                    
                    if coords_lock.0 != x || coords_lock.1 != y || coords_lock.2 != z || yaw_pitch_lock.0 != yaw || yaw_pitch_lock.1 != pitch {
                        true
                    } else {
                        false
                    }
                },
                None => {
                    true
                }
            };

            {
                match state.players.get(&current_entity_id) {
                    Some(player) => {
                        *player.coordinates.lock().await = (x, y, z);
                        
                        *player.yaw_pitch.lock().await = (yaw, pitch);
                    },
                    None => {}
                }
            }

            if changed_position {
                let request = WorldEvent::PlayerMove { entity_id: current_entity_id, x, y, z, yaw, pitch };
                let _ = main_tx.send(request).await;
            }

            // let request = WorldEvent::PlayerMove { entity_id: current_entity_id, x, y, z, yaw, pitch };
            // let _ = main_tx.send(request).await;

            return ReturnedData { bytes_to_drain: 10, username: None, entity_id: None }
        },
        // Message (0x0D)
        13 => {
            if data.len() < 66 {
                return ReturnedData { bytes_to_drain: 0, username: None, entity_id: None }
            }

            // refers to self, always -1
            // let _player_id = data[1];

            match String::from_utf8(data[2..=65].to_vec()) {
                Ok(message) => {
                    let request = WorldEvent::ChatMessage { entity_id: current_entity_id, message: message };
                    let _ = main_tx.send(request).await;
                },
                Err(_e) => {
                    packets::send_packet(packets::Packet::Disconnect(packets::DisconnectPacketS2C {
                        reason: String::from("Failed to get message!")
                    }), &mut stream).await;
                }
            }

            return ReturnedData { bytes_to_drain: 66, username: None, entity_id: None }
        },
        _ => {}
    }

    // 0
    ReturnedData { bytes_to_drain: 0, username: None, entity_id: None }
}