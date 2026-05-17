use tokio::{io::AsyncWriteExt, net::tcp::OwnedWriteHalf};

pub enum Packet {
    ServerIdentification(ServerIdentificationPacketS2C), // 0x00 or 0
    Ping, // 0x01 or 1
    LevelInitialize, // 0x02 or 2
    LevelDataChunk(LevelDataChunkPacketS2C), // 0x03 or 3
    LevelFinalize(LevelFinalizePacketS2C), // 0x04 or 4
    SetBlock(SetBlockPacketS2C), // 0x06 or 6
    SpawnPlayer(SpawnPlayerPacketS2C), // 0x07 or 7
    SetPositionOrientation(SetPositionOrientationPacketS2C), // 0x08 or 8
    DespawnPlayer(DespawnPlayerPacketS2C), // 0x0C or 12
    Message(MessagePacketS2C), // 0x0D or 13
    Disconnect(DisconnectPacketS2C), // 0x0E or 14
    UpdateUserType(UpdateUserTypePacketS2C), // 0x0F or 15
}

pub struct ServerIdentificationPacketS2C {
    pub protocol_version: u8,
    pub server_name: String,
    pub server_motd: String,
    pub user_type: u8
}

pub struct LevelDataChunkPacketS2C {
    pub chunk_len: i16,
    pub chunk_data: Vec<u8>,
    pub percent: u8
}

pub struct LevelFinalizePacketS2C {
    pub world_size_x: i16,
    pub world_size_y: i16,
    pub world_size_z: i16
}

pub struct SetBlockPacketS2C {
    pub x: i16,
    pub y: i16,
    pub z: i16,
    pub block_type: u8
}

pub struct SpawnPlayerPacketS2C {
    pub player_id: i8,
    pub player_name: String,
    pub x: i16,
    pub y: i16,
    pub z: i16,
    pub yaw: u8,
    pub pitch: u8
}

pub struct SetPositionOrientationPacketS2C {
    pub player_id: i8,
    pub x: i16,
    pub y: i16,
    pub z: i16,
    pub yaw: u8,
    pub pitch: u8
}

pub struct DespawnPlayerPacketS2C {
    pub player_id: i8
}

pub struct MessagePacketS2C {
    pub player_id: i8,
    pub message: String
}

pub struct DisconnectPacketS2C {
    pub reason: String
}

// 0x64 or 100 is for operator
// 0x00 or 0 for normal
pub struct UpdateUserTypePacketS2C {
    pub user_type: u8
}

pub async fn send_packet(packet: Packet, stream: &mut tokio::sync::MutexGuard<'_, OwnedWriteHalf>) {
    match packet {
        Packet::ServerIdentification(data) => {
            let mut buf: Vec<u8> = Vec::new();

            buf.push(0);
            buf.push(data.protocol_version);

            let server_name_bytes = data.server_name.as_bytes();

            if server_name_bytes.len() > 0 {
                for i in 0..64 {
                    if i > server_name_bytes.len() - 1 {
                        buf.push(32);
                    } else {
                        buf.push(server_name_bytes[i]);
                    }
                }
            } else {
                buf.extend_from_slice(&[0; 64]);
            }

            let server_motd_bytes = data.server_motd.as_bytes();

            if server_motd_bytes.len() > 0 {
                for i in 0..64 {
                    if i > server_motd_bytes.len() - 1 {
                        buf.push(32);
                    } else {
                        buf.push(server_motd_bytes[i]);
                    }
                }
            } else {
                buf.extend_from_slice(&[0; 64]);
            }

            buf.push(data.user_type);

            let _ = stream.write_all(&buf).await;
        },
        Packet::Ping => {
            let mut buf: Vec<u8> = Vec::new();

            buf.push(1);

            let _ = stream.write_all(&buf).await;
        }
        Packet::LevelInitialize => {
            let mut buf: Vec<u8> = Vec::new();

            buf.push(2);

            let _ = stream.write_all(&buf).await;
        },
        Packet::LevelDataChunk(data) => {
            let mut buf: Vec<u8> = Vec::new();

            buf.push(3);
            buf.extend_from_slice(&data.chunk_len.to_be_bytes());
            buf.extend_from_slice(&data.chunk_data);
            buf.push(data.percent);

            let _ = stream.write_all(&buf).await;
        },
        Packet::LevelFinalize(data) => {
            let mut buf: Vec<u8> = Vec::new();

            buf.push(4);
            buf.extend_from_slice(&data.world_size_x.to_be_bytes());
            buf.extend_from_slice(&data.world_size_y.to_be_bytes());
            buf.extend_from_slice(&data.world_size_z.to_be_bytes());

            let _ = stream.write_all(&buf).await;
        },
        Packet::SetBlock(data) => {
            let mut buf: Vec<u8> = Vec::new();

            buf.push(6);
            buf.extend_from_slice(&data.x.to_be_bytes());
            buf.extend_from_slice(&data.y.to_be_bytes());
            buf.extend_from_slice(&data.z.to_be_bytes());
            buf.push(data.block_type);

            let _ = stream.write_all(&buf).await;
        },
        Packet::SpawnPlayer(data) => {
            let mut buf: Vec<u8> = Vec::new();

            buf.push(7);
            buf.push(data.player_id as u8);
            
            let player_name_bytes = data.player_name.as_bytes();

            if player_name_bytes.len() > 0 {
                for i in 0..64 {
                    if i > player_name_bytes.len() - 1 {
                        buf.push(32);
                    } else {
                        buf.push(player_name_bytes[i]);
                    }
                }
            } else {
                buf.extend_from_slice(&[0; 64]);
            }

            buf.extend_from_slice(&data.x.to_be_bytes());
            buf.extend_from_slice(&data.y.to_be_bytes());
            buf.extend_from_slice(&data.z.to_be_bytes());
            buf.push(data.yaw);
            buf.push(data.pitch);

            let _ = stream.write_all(&buf).await;
        },
        Packet::SetPositionOrientation(data) => {
            let mut buf: Vec<u8> = Vec::new();

            buf.push(8);
            buf.push(data.player_id as u8);
            buf.extend_from_slice(&data.x.to_be_bytes());
            buf.extend_from_slice(&data.y.to_be_bytes());
            buf.extend_from_slice(&data.z.to_be_bytes());
            buf.push(data.yaw);
            buf.push(data.pitch);

            let _ = stream.write_all(&buf).await;
        },
        Packet::DespawnPlayer(data) => {
            let mut buf: Vec<u8> = Vec::new();

            buf.push(12);
            buf.push(data.player_id as u8);

            let _ = stream.write_all(&buf).await;
        },
        Packet::Message(data) => {
            let mut buf: Vec<u8> = Vec::new();

            buf.push(13);
            buf.push(data.player_id as u8);

            let message_bytes = data.message.as_bytes();

            if message_bytes.len() > 0 {
                for i in 0..64 {
                    if i > message_bytes.len() - 1 {
                        buf.push(32);
                    } else {
                        buf.push(message_bytes[i]);
                    }
                }
            } else {
                buf.extend_from_slice(&[0; 64]);
            }

            let _ = stream.write_all(&buf).await;
        },
        Packet::Disconnect(data) => {
            let mut buf: Vec<u8> = Vec::new();

            buf.push(14);

            let reason_bytes = data.reason.as_bytes();

            for i in 0..64 {
                if i > data.reason.len() - 1 {
                    buf.push(32);
                } else {
                    buf.push(reason_bytes[i]);
                }
            }

            let _ = stream.write_all(&buf).await;
        },
        Packet::UpdateUserType(data) => {
            let mut buf: Vec<u8> = Vec::new();

            buf.push(15);
            buf.push(data.user_type);

            let _ = stream.write_all(&buf).await;
        },
        _ => {}
    }
}