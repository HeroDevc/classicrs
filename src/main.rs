use classicserver::world::generate_new_world_buffer;
use classicserver::{ServerDatabase, ServerProperties, ServerState, WorldEvent, blocks, connection, packets, world};
use dashmap::{DashMap, DashSet};
use sqlx::types::chrono;
use tokio::net::TcpListener;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::sync::Mutex;
use tokio::time::interval;
use std::fs;
use std::io::{self, Write};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::mpsc::{self, Sender};

fn get_server_properties() -> ServerProperties {
    match fs::read_to_string("properties.txt") {
        Ok(content) => {
            let mut properties = ServerProperties {
                address: String::from("127.0.0.1"),
                port: 25565,
                width: 128,
                height: 64,
                server_name: String::from("A Classic Server"),
                server_motd: String::from("MOTD"),
                save_interval: 5
            };

            let split_lines: Vec<&str> = content.split("\n").map(|l| l.trim()).collect();

            for line in split_lines {
                let split_line: Vec<&str> = line.split("=").collect();

                match split_line[0] {
                    "address" => {
                        properties.address = split_line[1].to_string();
                    },
                    "port" => {
                        properties.port = match split_line[1].parse::<i16>() {
                            Ok(v) => v,
                            Err(_e) => 25565
                        };
                    },
                    "width" => {
                        properties.width = match split_line[1].parse::<i32>() {
                            Ok(v) => v,
                            Err(_e) => 128
                        };
                    },
                    "height" => {
                        properties.height = match split_line[1].parse::<i32>() {
                            Ok(v) => v,
                            Err(_e) => 64
                        };
                    },
                    "server_name" => {
                        properties.server_name = split_line[1].to_string();
                    },
                    "server_motd" => {
                        properties.server_motd = split_line[1].to_string();
                    },
                    "save_interval" => {
                        properties.save_interval = match split_line[1].parse::<i32>() {
                            Ok(v) => v,
                            Err(_e) => 5
                        };
                    },
                    _ => {}
                }
            }

            properties
        },
        Err(e) => {
            println!("[{}] Failed to read server properties: {}", chrono::Local::now().naive_local(), e);

            ServerProperties {
                address: String::from("127.0.0.1"),
                port: 25565,
                width: 128,
                height: 64,
                server_name: String::from("A Classic Server"),
                server_motd: String::from("MOTD"),
                save_interval: 5
            }
        }
    }
}

fn get_op_list() -> Arc<DashSet<String>> {
    match fs::read_to_string("opped.txt") {
        Ok(content) => {
            let split_lines: Vec<String> = content.split("\n").map(|l| l.trim().to_string()).collect();

            let list = Arc::new(DashSet::new());

            for line in split_lines {
                list.insert(line.to_lowercase());
            }

            list
        },
        Err(e) => {
            println!("[{}] Failed to read server properties: {}", chrono::Local::now().naive_local(), e);

            Arc::new(DashSet::new())
        }
    }
}

fn save_op_list(list: Arc<DashSet<String>>) {
    match fs::OpenOptions::new().write(true).truncate(true).open("opped.txt") {
        Ok(mut file) => {
            let buffer: Vec<String> = <DashSet<String> as Clone>::clone(&list).into_iter().collect();

            for i in 0..buffer.len() {
                if buffer[i] == "" {
                    continue;
                }

                if i + 1 > buffer.len() - 1 {
                    match file.write(buffer[i].as_bytes()) {
                        Ok(_) => {},
                        Err(e) => {
                            println!("[{}] Failed to write to opped.txt: {}", chrono::Local::now().naive_local(), e);
                        }
                    }
                } else {
                    match file.write(format!("{}\n", buffer[i]).as_bytes()) {
                        Ok(_) => {},
                        Err(e) => {
                            println!("[{}] Failed to write to opped.txt: {}", chrono::Local::now().naive_local(), e);
                        }
                    }
                }
            }

            println!("[{}] Saved opped.txt!", chrono::Local::now().naive_local());
        },
        Err(e) => {
            println!("[{}] Failed to open opped.txt: {}", chrono::Local::now().naive_local(), e);
        }
    }
}

fn get_banned_list() -> Arc<DashSet<String>> {
    match fs::read_to_string("banned.txt") {
        Ok(content) => {
            let split_lines: Vec<String> = content.split("\n").map(|l| l.trim().to_string()).collect();

            let list = Arc::new(DashSet::new());

            for line in split_lines {
                list.insert(line.to_lowercase());
            }

            list
        },
        Err(e) => {
            println!("[{}] Failed to read server properties: {}", chrono::Local::now().naive_local(), e);

            Arc::new(DashSet::new())
        }
    }
}

fn save_banned_list(list: Arc<DashSet<String>>) {
    match fs::OpenOptions::new().write(true).truncate(true).open("banned.txt") {
        Ok(mut file) => {
            let buffer: Vec<String> = <DashSet<String> as Clone>::clone(&list).into_iter().collect();

            for i in 0..buffer.len() {
                if buffer[i] == "" {
                    continue;
                }

                if i + 1 > buffer.len() - 1 {
                    match file.write(buffer[i].as_bytes()) {
                        Ok(_) => {},
                        Err(e) => {
                            println!("[{}] Failed to write to banned.txt: {}", chrono::Local::now().naive_local(), e);
                        }
                    }
                } else {
                    match file.write(format!("{}\n", buffer[i]).as_bytes()) {
                        Ok(_) => {},
                        Err(e) => {
                            println!("[{}] Failed to write to banned.txt: {}", chrono::Local::now().naive_local(), e);
                        }
                    }
                }
            }

            println!("[{}] Saved banned.txt!", chrono::Local::now().naive_local());
        },
        Err(e) => {
            println!("[{}] Failed to open banned.txt: {}", chrono::Local::now().naive_local(), e);
        }
    }
}

async fn start_console_listener(state: ServerState) {
    let stdin = tokio::io::stdin();
    let mut reader = BufReader::new(stdin).lines();

    while let Ok(Some(line)) = reader.next_line().await {
        let split_line: Vec<&str> = line.trim().split(" ").collect();

        match split_line[0] {
            "help" | "?" => {
                println!("stop - stops the server.\nlist - list of online players.\nsay <message> - send a message to chat.\nop <player> - make a player operator.\ndeop <player> - remove operator from player.\nkick <player> - kick a player.\nban <player> - ban a player.\nunban <player> - unban a player.");
            }
            "stop" => {
                println!("[{}] Stopping server...", chrono::Local::now().naive_local());

                save_op_list(state.opped_players);

                save_banned_list(state.banned_players);

                let world = state.world.get_uncompressed_world();
                state.database.save_world(world).await;

                std::process::exit(0);
            }
            "list" => {
                let players: Vec<String> = state.players.iter()
                    .map(|r| r.value().username.clone())
                    .collect();

                println!("[{}] {} Player(s) online: {}", chrono::Local::now().naive_local(), players.len(), players.join(", "));
            },
            "say" => {
                let typed_message = &line[4..line.len()];

                let msg = format!("&d[SERVER] {}", typed_message);

                let targets: Vec<Arc<Mutex<OwnedWriteHalf>>> = state.players.iter()
                    .filter(|r| {
                        r.value().spawned_in.load(std::sync::atomic::Ordering::Relaxed)
                    })
                    .map(|r| Arc::clone(&r.value().stream))
                    .collect();

                for stream_arc in targets {
                    let mut stream = stream_arc.lock().await;

                    packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                        player_id: 1,
                        message: msg.clone()
                    }), &mut stream).await;
                }
            },
            "op" => {
                if split_line.len() < 2 {
                    println!("[{}] Player name is required!", chrono::Local::now().naive_local());

                    continue;
                }

                if split_line[1].len() > 16 {
                    println!("[{}] Player name is bigger than 16 characters!", chrono::Local::now().naive_local());

                    continue;
                }

                state.opped_players.insert(split_line[1].to_string().to_lowercase());

                let player_stream_vec: Vec<Arc<Mutex<OwnedWriteHalf>>> = {
                    state.players.iter()
                        .filter(|r| r.value().username == split_line[1].to_string())
                        .map(|r| Arc::clone(&r.value().stream))
                        .collect()
                };

                if player_stream_vec.len() > 0 {
                    let mut lock = player_stream_vec[0].lock().await;

                    packets::send_packet(packets::Packet::UpdateUserType(packets::UpdateUserTypePacketS2C {
                        user_type: 100
                    }), &mut lock).await;

                    println!("[{}] Made {} server operator!", chrono::Local::now().naive_local(), split_line[1]);
                } else {
                    println!("[{}] Can't find player named \"{}\"", chrono::Local::now().naive_local(), split_line[1]);
                }
            },
            "deop" => {
                if split_line.len() < 2 {
                    println!("[{}] Player name is required!", chrono::Local::now().naive_local());

                    continue;
                }

                if split_line[1].len() > 16 {
                    println!("[{}] Player name is bigger than 16 characters!", chrono::Local::now().naive_local());

                    continue;
                }

                state.opped_players.remove(&split_line[1].to_lowercase());

                let player_stream_vec: Vec<Arc<Mutex<OwnedWriteHalf>>> = {
                    state.players.iter()
                        .filter(|r| r.value().username == split_line[1].to_string())
                        .map(|r| Arc::clone(&r.value().stream))
                        .collect()
                };

                if player_stream_vec.len() > 0 {
                    let mut lock = player_stream_vec[0].lock().await;

                    packets::send_packet(packets::Packet::UpdateUserType(packets::UpdateUserTypePacketS2C {
                        user_type: 0
                    }), &mut lock).await;

                    println!("[{}] {} is no longer a server operator!", chrono::Local::now().naive_local(), split_line[1]);
                } else {
                    println!("[{}] Can't find player named \"{}\"", chrono::Local::now().naive_local(), split_line[1]);
                }
            },
            "kick" => {
                if split_line.len() < 2 {
                    println!("[{}] Player name is required!", chrono::Local::now().naive_local());

                    continue;
                }

                if split_line[1].len() > 16 {
                    println!("[{}] Player name is bigger than 16 characters!", chrono::Local::now().naive_local());

                    continue;
                }

                let player_stream_vec: Vec<Arc<Mutex<OwnedWriteHalf>>> = {
                    state.players.iter()
                        .filter(|r| r.value().username == split_line[1].to_string())
                        .map(|r| Arc::clone(&r.value().stream))
                        .collect()
                };

                if player_stream_vec.len() > 0 {
                    let mut lock = player_stream_vec[0].lock().await;

                    packets::send_packet(packets::Packet::Disconnect(packets::DisconnectPacketS2C {
                        reason: String::from("You've been kicked!")
                    }), &mut lock).await;
                }
            },
            "ban" => {
                if split_line.len() < 2 {
                    println!("[{}] Player name is required!", chrono::Local::now().naive_local());

                    continue;
                }

                if split_line[1].len() > 16 {
                    println!("[{}] Player name is bigger than 16 characters!", chrono::Local::now().naive_local());

                    continue;
                }

                state.banned_players.insert(split_line[1].to_string().to_lowercase());

                let player_stream_vec: Vec<Arc<Mutex<OwnedWriteHalf>>> = {
                    state.players.iter()
                        .filter(|r| r.value().username == split_line[1].to_string())
                        .map(|r| Arc::clone(&r.value().stream))
                        .collect()
                };

                if player_stream_vec.len() > 0 {
                    let mut lock = player_stream_vec[0].lock().await;

                    packets::send_packet(packets::Packet::Disconnect(packets::DisconnectPacketS2C {
                        reason: String::from("You've been banned!")
                    }), &mut lock).await;
                }

                println!("[{}] Banned {}!", chrono::Local::now().naive_local(), split_line[1]);
            },
            "unban" => {
                if split_line.len() < 2 {
                    println!("[{}] Player name is required!", chrono::Local::now().naive_local());

                    continue;
                }

                if split_line[1].len() > 16 {
                    println!("[{}] Player name is bigger than 16 characters!", chrono::Local::now().naive_local());

                    continue;
                }

                state.banned_players.remove(&split_line[1].to_lowercase());

                println!("[{}] Unbanned {}!", chrono::Local::now().naive_local(), split_line[1]);
            },
            _ => println!("[{}] Unknown command: {}", chrono::Local::now().naive_local(), line),
        }
    }
}

fn check_file_existence() {
    match fs::exists("opped.txt") {
        Ok(v) => {
            if !v {
                match fs::File::create("opped.txt") {
                    Ok(_) => {},
                    Err(e) => {
                        println!("[{}] Error while creating opped.txt: {}", chrono::Local::now().naive_local(), e);
                    }
                }
            }
        },
        Err(e) => {
            println!("[{}] Error while checking opped.txt existence: {}", chrono::Local::now().naive_local(), e);
        }
    }

    match fs::exists("banned.txt") {
        Ok(v) => {
            if !v {
                match fs::File::create("banned.txt") {
                    Ok(_) => {},
                    Err(e) => {
                        println!("[{}] Error while creating banned.txt: {}", chrono::Local::now().naive_local(), e);
                    }
                }
            }
        },
        Err(e) => {
            println!("[{}] Error while checking banned.txt existence: {}", chrono::Local::now().naive_local(), e);
        }
    }

    // default properties.txt:
    // address=127.0.0.1
    // port=25565
    // width=128
    // height=64
    // server_name=A Classic Server
    // server_motd=My MOTD
    // save_interval=5
    match fs::exists("properties.txt") {
        Ok(v) => {
            if !v {
                match fs::File::create("properties.txt") {
                    Ok(mut f) => {
                        match f.write_all(format!("address=127.0.0.1\nport=25565\nwidth=128\nheight=64\nserver_name=A Classic Server\nserver_motd=My MOTD\nsave_interval=5").as_bytes()) {
                            Ok(_) => {},
                            Err(e) => {
                                println!("[{}] Error while writing properties.txt: {}", chrono::Local::now().naive_local(), e);
                            }
                        }
                    },
                    Err(e) => {
                        println!("[{}] Error while creating properties.txt: {}", chrono::Local::now().naive_local(), e);
                    }
                }
            }
        },
        Err(e) => {
            println!("[{}] Error while checking properties.txt existence: {}", chrono::Local::now().naive_local(), e);
        }
    }
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let properties = get_server_properties();

    let listener = TcpListener::bind(format!("{}:{}", properties.address, properties.port)).await?;
    println!("[{}] Started server on {}:{}", chrono::Local::now().naive_local(), properties.address, properties.port);

    // let world_width = 128;
    // let world_height = 64;

    check_file_existence();

    let state = ServerState {
        players: Arc::new(DashMap::new()),
        world: world::World {
            width: properties.width,
            height: properties.height,
            map: generate_new_world_buffer(properties.width, properties.height)
        },
        opped_players: get_op_list(),
        banned_players: get_banned_list(),
        server_name: properties.server_name,
        server_motd: properties.server_motd,
        database: ServerDatabase {
            world_db: Arc::new(Mutex::new(None))
        }
    };

    state.database.connect_sqlite().await;

    let mut cloned_state = state.clone();

    // players_ref.world.generate_world();
    let db_world = cloned_state.database.get_world().await;

    match db_world {
        Some(v) => {
            cloned_state.world.load_world(v);
        },
        None => {
            cloned_state.world.generate_world();
        }
    }

    // state.database.save_world(state.world.get_world()).await;
    // state.database.get_world().await;

    let console_handle = cloned_state.clone();

    // console input
    tokio::spawn(async move {
        start_console_listener(console_handle).await;
    });

    let world_save_handle = cloned_state.clone();

    // automatic world saving
    tokio::spawn(async move {
        let mut tick_interval = interval(Duration::from_secs(properties.save_interval as u64 * 60));

        loop {
            tick_interval.tick().await;

            println!("[{}] Saving world...", chrono::Local::now().naive_local());

            let player_streams: Vec<(i8, Arc<Mutex<OwnedWriteHalf>>)> = world_save_handle.players.iter()
                .map(|r| (r.key().clone(), Arc::clone(&r.value().stream))).collect();

            let msg = format!("&dSaving world...");

            for (id, stream_arc) in &player_streams {
                let mut stream = stream_arc.lock().await;

                packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                    player_id: *id,
                    message: msg.clone()
                }), &mut stream).await;
            }

            let world = world_save_handle.world.get_uncompressed_world();
            world_save_handle.database.save_world(world).await;

            println!("[{}] Done saving world!", chrono::Local::now().naive_local());

            let msg = format!("&dDone saving world...");

            for (id, stream_arc) in player_streams {
                let mut stream = stream_arc.lock().await;

                packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                    player_id: id,
                    message: msg.clone()
                }), &mut stream).await;
            }
        }
    });

    // main
    let (main_tx, mut main_rx) = mpsc::channel::<WorldEvent>(512);

    tokio::spawn(async move {
        let mut tick_interval = interval(Duration::from_millis(50));

        let mut ticks: i64 = 0;

        loop {
            tick_interval.tick().await;
            
            let start = std::time::Instant::now();

            ticks += 1;

            if ticks > 24000 {
                ticks = 0
            }

            while let Ok(request) = main_rx.try_recv() {
                match request {
                    WorldEvent::PlayerJoined { entity_id } => {
                        let player_name = {
                            cloned_state.players.get(&entity_id).map(|r| r.value().username.clone())
                        };

                        // fix this code in the future (maybe)
                        if let Some(username) = player_name {
                            let player_streams: Vec<(i8, Arc<Mutex<OwnedWriteHalf>>, Arc<tokio::sync::Mutex<(i16, i16, i16)>>, Arc<tokio::sync::Mutex<(u8, u8)>>, String)> = cloned_state.players.iter()
                                .map(|r| (r.key().clone(), Arc::clone(&r.value().stream), Arc::clone(&r.value().coordinates), Arc::clone(&r.value().yaw_pitch), r.value().username.clone())).collect();

                            let entity_stream: Vec<Arc<Mutex<OwnedWriteHalf>>> = cloned_state.players.iter()
                                .filter(|r| *r.key() == entity_id)
                                .map(|r| Arc::clone(&r.value().stream))
                                .collect();

                            println!("[{}] {} joined the game", chrono::Local::now().naive_local(), username);

                            let msg = format!("&e{} joined the game", username);

                            for (id, stream_arc, coords_arc, yaw_pitch_arc, stream_player_name) in player_streams {
                                let mut stream = stream_arc.lock().await;

                                packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                    player_id: entity_id,
                                    message: msg.clone()
                                }), &mut stream).await;

                                if id != entity_id {
                                    let coords = {
                                        let lock = coords_arc.lock().await;

                                        (lock.0, lock.1, lock.2)
                                    };

                                    let yaw_pitch = {
                                        let lock = yaw_pitch_arc.lock().await;

                                        (lock.0, lock.1)
                                    };

                                    packets::send_packet(packets::Packet::SpawnPlayer(packets::SpawnPlayerPacketS2C {
                                        player_id: entity_id,
                                        player_name: username.clone(),
                                        x: coords.0,
                                        y: coords.1,
                                        z: coords.2,
                                        yaw: yaw_pitch.0,
                                        pitch: yaw_pitch.1
                                    }), &mut stream).await;

                                    if entity_stream.len() > 0 {
                                        let mut entity_stream = entity_stream[0].lock().await;

                                        // SpawnPlayer packet is working too but somehow the official client sees duplicate players

                                        // packets::send_packet(packets::Packet::SpawnPlayer(packets::SpawnPlayerPacketS2C {
                                        //     player_id: id,
                                        //     player_name: stream_player_name.clone(),
                                        //     x: coords.0,
                                        //     y: coords.1,
                                        //     z: coords.2,
                                        //     yaw: yaw_pitch.0,
                                        //     pitch: yaw_pitch.1
                                        // }), &mut entity_stream).await;

                                        packets::send_packet(packets::Packet::SetPositionOrientation(packets::SetPositionOrientationPacketS2C {
                                            player_id: id,
                                            x: coords.0,
                                            y: coords.1,
                                            z: coords.2,
                                            yaw: yaw_pitch.0,
                                            pitch: yaw_pitch.1
                                        }), &mut entity_stream).await;
                                    }
                                }
                            }

                            // let player_streams: Vec<(i8, Arc<Mutex<OwnedWriteHalf>>)> = players_ref.players.iter()
                            //     .map(|r| (r.key().clone(), Arc::clone(&r.value().stream))).collect();

                            // println!("[{}] {} joined the game", chrono::Local::now().naive_local(), username);

                            // let msg = format!("&e{} joined the game", username);

                            // for (id, stream_arc) in player_streams {
                            //     let mut stream = stream_arc.lock().await;

                            //     packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                            //         player_id: entity_id,
                            //         message: msg.clone()
                            //     }), &mut stream).await;

                            //     if id != entity_id {
                            //         packets::send_packet(packets::Packet::SpawnPlayer(packets::SpawnPlayerPacketS2C {
                            //             player_id: entity_id,
                            //             player_name: username.clone(),
                            //             x: (players_ref.world.width / 2 * 32) as i16,
                            //             y: 6 * 32,
                            //             z: (players_ref.world.width / 2 * 32) as i16,
                            //             yaw: 0,
                            //             pitch: 0
                            //         }), &mut stream).await;
                            //     }
                            // }
                        }
                    },
                    WorldEvent::PlayerLeft { entity_id } => {
                        let player_name = {
                            cloned_state.players.get(&entity_id).map(|r| r.value().username.clone())
                        };

                        if let Some(username) = player_name {
                            let player_streams: Vec<(i8, Arc<Mutex<OwnedWriteHalf>>)> = cloned_state.players.iter()
                                .map(|r| (r.key().clone(), Arc::clone(&r.value().stream))).collect();

                            println!("[{}] {} left the game", chrono::Local::now().naive_local(), username);

                            let msg = format!("&e{} left the game", username);

                            for (id, stream_arc) in player_streams {
                                let mut stream = stream_arc.lock().await;

                                packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                    player_id: entity_id,
                                    message: msg.clone()
                                }), &mut stream).await;

                                if id != entity_id {
                                    packets::send_packet(packets::Packet::DespawnPlayer(packets::DespawnPlayerPacketS2C {
                                        player_id: entity_id
                                    }), &mut stream).await;
                                }
                            }
                        }

                        cloned_state.players.remove(&entity_id);
                    },
                    WorldEvent::BlockUpdate { x, y, z, mode, block_type } => {
                        // 0 mode is destroyed, 1 mode is placed
                        if mode == 0 {
                            cloned_state.world.update_block(x, y, z, blocks::Blocks::Air.id());

                            for player in cloned_state.players.iter() {
                                let stream_arc = Arc::clone(&player.value().stream);

                                let mut lock = stream_arc.lock().await;

                                packets::send_packet(packets::Packet::SetBlock(packets::SetBlockPacketS2C {
                                    x: x,
                                    y: y,
                                    z: z,
                                    block_type: blocks::Blocks::Air.id()
                                }), &mut lock).await;
                            }
                        } else if mode == 1 {
                            cloned_state.world.update_block(x, y, z, block_type);

                            for player in cloned_state.players.iter() {
                                let stream_arc = Arc::clone(&player.value().stream);

                                let mut lock = stream_arc.lock().await;

                                packets::send_packet(packets::Packet::SetBlock(packets::SetBlockPacketS2C {
                                    x: x,
                                    y: y,
                                    z: z,
                                    block_type: block_type
                                }), &mut lock).await;
                            }
                        }
                    },
                    WorldEvent::ChatMessage { entity_id, message } => {
                        // println!("Message: {}", message);

                        if message.starts_with("/") {
                            let player_name = {
                                match cloned_state.players.get(&entity_id).map(|r| r.value().username.clone()) {
                                    Some(v) => v,
                                    None => String::new()
                                }
                            };

                            println!("[{}] {} tried to run a command: {}", chrono::Local::now().naive_local(), player_name, message);

                            let split_message: Vec<&str> = message.split(" ").collect();

                            let player_stream = {
                                cloned_state.players.get(&entity_id).map(|r| Arc::clone(&r.value().stream))
                            };

                            if let Some(stream_arc) = player_stream {
                                let mut stream = stream_arc.lock().await;

                                match split_message[0] {
                                    "/op" => {
                                        if !cloned_state.opped_players.contains(&player_name.to_lowercase()) {
                                            packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                                player_id: entity_id,
                                                message: String::from("&cYou must be an operator to do that!")
                                            }), &mut stream).await;

                                            continue;
                                        }

                                        if split_message.len() < 2 {
                                            packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                                player_id: entity_id,
                                                message: String::from("&cPlayer name is required!")
                                            }), &mut stream).await;

                                            continue;
                                        }

                                        if split_message[1].len() > 16 {
                                            packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                                player_id: entity_id,
                                                message: String::from("&cPlayer name is bigger than 16 characters!")
                                            }), &mut stream).await;

                                            continue;
                                        }

                                        cloned_state.opped_players.insert(split_message[1].to_string().to_lowercase());

                                        packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                            player_id: entity_id,
                                            message: format!("Made {} operator!", split_message[1])
                                        }), &mut stream).await;

                                        drop(stream);

                                        let op_player_stream_vec: Vec<Arc<Mutex<OwnedWriteHalf>>> = {
                                            cloned_state.players.iter()
                                                .filter(|r| r.value().username == split_message[1].to_string())
                                                .map(|r| Arc::clone(&r.value().stream))
                                                .collect()
                                        };

                                        if op_player_stream_vec.len() > 0 {
                                            let mut lock = op_player_stream_vec[0].lock().await;

                                            packets::send_packet(packets::Packet::UpdateUserType(packets::UpdateUserTypePacketS2C {
                                                user_type: 100
                                            }), &mut lock).await;
                                        }
                                    },
                                    "/deop" => {
                                        if !cloned_state.opped_players.contains(&player_name.to_lowercase()) {
                                            packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                                player_id: entity_id,
                                                message: String::from("&cYou must be an operator to do that!")
                                            }), &mut stream).await;

                                            continue;
                                        }

                                        if split_message.len() < 2 {
                                            packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                                player_id: entity_id,
                                                message: String::from("&cPlayer name is required!")
                                            }), &mut stream).await;

                                            continue;
                                        }

                                        if split_message[1].len() > 16 {
                                            packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                                player_id: entity_id,
                                                message: String::from("&cPlayer name is bigger than 16 characters!")
                                            }), &mut stream).await;

                                            continue;
                                        }

                                        cloned_state.opped_players.remove(&split_message[1].to_lowercase());

                                        packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                            player_id: entity_id,
                                            message: format!("{} is no longer an operator!", split_message[1])
                                        }), &mut stream).await;

                                        drop(stream);

                                        let op_player_stream_vec: Vec<Arc<Mutex<OwnedWriteHalf>>> = {
                                            cloned_state.players.iter()
                                                .filter(|r| r.value().username == split_message[1].to_string())
                                                .map(|r| Arc::clone(&r.value().stream))
                                                .collect()
                                        };

                                        if op_player_stream_vec.len() > 0 {
                                            let mut lock = op_player_stream_vec[0].lock().await;

                                            packets::send_packet(packets::Packet::UpdateUserType(packets::UpdateUserTypePacketS2C {
                                                user_type: 0
                                            }), &mut lock).await;
                                        }
                                    },
                                    "/kick" => {
                                        if !cloned_state.opped_players.contains(&player_name.to_lowercase()) {
                                            packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                                player_id: entity_id,
                                                message: String::from("&cYou must be an operator to do that!")
                                            }), &mut stream).await;

                                            continue;
                                        }

                                        if split_message.len() < 2 {
                                            packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                                player_id: entity_id,
                                                message: String::from("&cPlayer name is required!")
                                            }), &mut stream).await;

                                            continue;
                                        }

                                        if split_message[1].len() > 16 {
                                            packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                                player_id: entity_id,
                                                message: String::from("&cPlayer name is bigger than 16 characters!")
                                            }), &mut stream).await;

                                            continue;
                                        }

                                        drop(stream);

                                        let kicked_player_stream_vec: Vec<Arc<Mutex<OwnedWriteHalf>>> = {
                                            cloned_state.players.iter()
                                                .filter(|r| r.value().username == split_message[1].to_string())
                                                .map(|r| Arc::clone(&r.value().stream))
                                                .collect()
                                        };

                                        if kicked_player_stream_vec.len() > 0 {
                                            let mut lock = kicked_player_stream_vec[0].lock().await;

                                            packets::send_packet(packets::Packet::Disconnect(packets::DisconnectPacketS2C {
                                                reason: String::from("You've been kicked!")
                                            }), &mut lock).await;
                                        }
                                    },
                                    "/ban" => {
                                        if !cloned_state.opped_players.contains(&player_name.to_lowercase()) {
                                            packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                                player_id: entity_id,
                                                message: String::from("&cYou must be an operator to do that!")
                                            }), &mut stream).await;

                                            continue;
                                        }

                                        if split_message.len() < 2 {
                                            packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                                player_id: entity_id,
                                                message: String::from("&cPlayer name is required!")
                                            }), &mut stream).await;

                                            continue;
                                        }

                                        if split_message[1].len() > 16 {
                                            packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                                player_id: entity_id,
                                                message: String::from("&cPlayer name is bigger than 16 characters!")
                                            }), &mut stream).await;

                                            continue;
                                        }

                                        cloned_state.banned_players.insert(split_message[1].to_string().to_lowercase());

                                        packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                            player_id: entity_id,
                                            message: format!("Banned {}!", split_message[1])
                                        }), &mut stream).await;

                                        drop(stream);

                                        let banned_player_stream_vec: Vec<Arc<Mutex<OwnedWriteHalf>>> = {
                                            cloned_state.players.iter()
                                                .filter(|r| r.value().username == split_message[1].to_string())
                                                .map(|r| Arc::clone(&r.value().stream))
                                                .collect()
                                        };

                                        if banned_player_stream_vec.len() > 0 {
                                            let mut lock = banned_player_stream_vec[0].lock().await;

                                            packets::send_packet(packets::Packet::Disconnect(packets::DisconnectPacketS2C {
                                                reason: String::from("You're banned!")
                                            }), &mut lock).await;
                                        }
                                    },
                                    "/unban" => {
                                        if !cloned_state.opped_players.contains(&player_name.to_lowercase()) {
                                            packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                                player_id: entity_id,
                                                message: String::from("&cYou must be an operator to do that!")
                                            }), &mut stream).await;

                                            continue;
                                        }

                                        if split_message.len() < 2 {
                                            packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                                player_id: entity_id,
                                                message: String::from("&cPlayer name is required!")
                                            }), &mut stream).await;

                                            continue;
                                        }

                                        if split_message[1].len() > 16 {
                                            packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                                player_id: entity_id,
                                                message: String::from("&cPlayer name is bigger than 16 characters!")
                                            }), &mut stream).await;

                                            continue;
                                        }

                                        cloned_state.banned_players.remove(&split_message[1].to_lowercase());

                                        packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                            player_id: entity_id,
                                            message: format!("Unbanned {}!", split_message[1])
                                        }), &mut stream).await;
                                    },
                                    "/tp" => {
                                        if !cloned_state.opped_players.contains(&player_name.to_lowercase()) {
                                            packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                                player_id: entity_id,
                                                message: String::from("&cYou must be an operator to do that!")
                                            }), &mut stream).await;

                                            continue;
                                        }

                                        if split_message.len() < 2 {
                                            packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                                player_id: entity_id,
                                                message: String::from("&cPlayer name is required!")
                                            }), &mut stream).await;

                                            continue;
                                        }

                                        if split_message[1].len() > 16 {
                                            packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                                player_id: entity_id,
                                                message: String::from("&cPlayer name is bigger than 16 characters!")
                                            }), &mut stream).await;

                                            continue;
                                        }

                                        let tp_player_stream_vec: Vec<Arc<Mutex<(i16, i16, i16)>>> = {
                                            cloned_state.players.iter()
                                                .filter(|r| r.value().username == split_message[1].to_string())
                                                .map(|r| Arc::clone(&r.value().coordinates))
                                                .collect()
                                        };

                                        if tp_player_stream_vec.len() > 0 {
                                            let lock = tp_player_stream_vec[0].lock().await;

                                            packets::send_packet(packets::Packet::SetPositionOrientation(packets::SetPositionOrientationPacketS2C {
                                                player_id: -1,
                                                x: lock.0,
                                                y: lock.1,
                                                z: lock.2,
                                                yaw: 0,
                                                pitch: 0
                                            }), &mut stream).await;
                                        }
                                    },
                                    "/list" => {
                                        let players: Vec<String> = cloned_state.players.iter()
                                            .map(|r| r.value().username.clone())
                                            .collect();

                                        packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                            player_id: entity_id,
                                            message: format!("{} Player(s) online: {}", players.len(), players.join(", "))
                                        }), &mut stream).await;
                                    },
                                    _ => {}
                                }
                            }
                        } else {
                            let player_name = {
                                cloned_state.players.get(&entity_id).map(|r| r.value().username.clone())
                            };

                            if let Some(username) = player_name {
                                println!("[{}] <{}> {}", chrono::Local::now().naive_local(), username, message);

                                let msg = format!("<{}> {}", username, message);

                                for player in cloned_state.players.iter() {
                                    let stream_arc = Arc::clone(&player.value().stream);

                                    let mut lock = stream_arc.lock().await;

                                    packets::send_packet(packets::Packet::Message(packets::MessagePacketS2C {
                                        player_id: entity_id,
                                        message: msg.clone()
                                    }), &mut lock).await;
                                }
                            }
                        }
                    },
                    WorldEvent::PlayerMove { entity_id, x, y, z, yaw, pitch } => {
                        let targets: Vec<Arc<Mutex<OwnedWriteHalf>>> = cloned_state.players.iter()
                            .filter(|r| {
                                r.key() != &entity_id && r.value().spawned_in.load(std::sync::atomic::Ordering::Relaxed)
                            })
                            .map(|r| Arc::clone(&r.value().stream))
                            .collect();

                        for stream_arc in targets {
                            let mut stream = stream_arc.lock().await;

                            packets::send_packet(packets::Packet::SetPositionOrientation(packets::SetPositionOrientationPacketS2C {
                                player_id: entity_id,
                                x: x,
                                y: y,
                                z: z,
                                yaw: yaw,
                                pitch: pitch
                            }), &mut stream).await;
                        }
                    }
                }
            }

            // send ping packet every 5 seconds
            if ticks % 100 as i64 == 0 {
                for player in cloned_state.players.iter() {
                    let stream_arc = Arc::clone(&player.value().stream);

                    let mut lock = stream_arc.lock().await;

                    packets::send_packet(packets::Packet::Ping, &mut lock).await;
                }
            }

            let elapsed = start.elapsed();
            if elapsed > Duration::from_millis(50) {
                println!("[{}] Can't keep up! Tick took {:?}", chrono::Local::now().naive_local(), elapsed);
            }
        }
    });

    loop {
        let (stream, _addr) = listener.accept().await?;
        // println!("New client connected: {:?}", addr);

        let players_ref = state.clone();
        let cloned_main_tx = main_tx.clone();

        tokio::spawn(async move {
            handle_connection(stream, players_ref, cloned_main_tx).await;
        });
    }
}

async fn handle_connection(stream: TcpStream, server_state: ServerState, main_tx: Sender<WorldEvent>) {
    let mut data: Vec<u8> = Vec::new();

    let mut buffer = [0; 1024];

    let (mut reader, writer) = stream.into_split();
    let shared_writer = Arc::new(Mutex::new(writer));

    let mut username = String::new();
    let mut entity_id = -1;

    loop {
        let bytes_read = match reader.read(&mut buffer).await {
            Ok(0) => {
                // println!("Client disconnected.");

                let request = WorldEvent::PlayerLeft { entity_id: entity_id };

                let _ = main_tx.send(request).await;

                // println!("whole data: {:?}", data);

                break;
            }
            Ok(n) => n,
            Err(e) => {
                println!("[{}] Failed to read from socket: {}", chrono::Local::now().naive_local(), e);

                let request = WorldEvent::PlayerLeft { entity_id: entity_id };

                let _ = main_tx.send(request).await;

                return;
            }
        };

        if bytes_read > 0 {
            data.append(&mut buffer[..bytes_read].into());
        }

        while !data.is_empty() {
            let item_to_remove = connection::parse_data(data.clone(), shared_writer.clone(), server_state.clone(), username.clone(), entity_id, &main_tx).await;

            // println!("----------\ndata before drain: {:?}", data);

            if let Some(id) = item_to_remove.entity_id {
                entity_id = id;
            }

            if let Some(name) = item_to_remove.username {
                username = name;
            }

            if item_to_remove.bytes_to_drain > 0 {
                data.drain(..item_to_remove.bytes_to_drain);
            } else {
                break;
            }

            // println!("data after drain: {:?}\n-----", data);
        }
    }
}
