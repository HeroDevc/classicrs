use std::{io::Write, sync::{Arc, atomic::AtomicU8}};
use flate2::{Compression, write::GzEncoder};

use crate::blocks;

#[derive(Debug, Clone)]
pub struct World {
    pub width: i32,
    pub height: i32,
    pub map: Arc<Vec<AtomicU8>>
}

pub fn generate_new_world_buffer(width: i32, height: i32) -> Arc<Vec<AtomicU8>> {
    let capacity = width * width * height;
    let mut world: Vec<AtomicU8> = Vec::with_capacity(capacity as usize);

    for _ in 0..capacity {
        world.push(AtomicU8::new(0))
    }

    Arc::new(world)
}

impl World {
    pub fn generate_world(&self) {
        for y in 0..self.height {
            for z in 0..self.width {
                for x in 0..self.width {
                    let idx = (y * (self.width * self.width)) + (z * self.width) + x;

                    if y == 0 {
                        self.map[idx as usize].store(blocks::Blocks::Bedrock.id().into(), std::sync::atomic::Ordering::Relaxed);
                    } else if y < 4 {
                        self.map[idx as usize].store(blocks::Blocks::Dirt.id().into(), std::sync::atomic::Ordering::Relaxed);
                    } else if y == 4 {
                        self.map[idx as usize].store(blocks::Blocks::GrassBlock.id().into(), std::sync::atomic::Ordering::Relaxed);
                    } else {
                        self.map[idx as usize].store(blocks::Blocks::Air.id().into(), std::sync::atomic::Ordering::Relaxed);
                    }
                }
            }
        }
    }

    pub fn get_world(&self) -> Vec<u8> {
        let mut buf: Vec<u8> = Vec::new();

        let map_size: i32 = self.width * self.width  * self.height;

        buf.extend_from_slice(&map_size.to_be_bytes());

        let map: Vec<u8> = self.map.iter().map(|b| b.load(std::sync::atomic::Ordering::Relaxed)).collect();

        buf.extend_from_slice(&map);

        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(&buf).unwrap();
        encoder.finish().unwrap()
    }

    pub fn get_uncompressed_world(&self) -> Vec<u8> {
        let map: Vec<u8> = self.map.iter().map(|b| b.load(std::sync::atomic::Ordering::Relaxed)).collect();

        map
    }

    pub fn update_block(&self, x: i16, y: i16, z: i16, block: u8) {
        let idx = (y as usize * (self.width as usize * self.width as usize)) + (z as usize * self.width as usize) + x as usize;

        self.map[idx as usize].store(block, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn load_world(&mut self, world: Vec<u8>) {
        for y in 0..self.height {
            for z in 0..self.width {
                for x in 0..self.width {
                    let idx = (y * (self.width * self.width)) + (z * self.width) + x;

                    self.map[idx as usize].store(world[idx as usize], std::sync::atomic::Ordering::Relaxed);
                }
            }
        }
    }
}