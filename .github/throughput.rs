use std::{hint::black_box,time::Instant};
fn main(){
 let q=["gateway sessions", "tools", "MCP server", "configuration file", "terminal", "model", "how to compact a transcript", "provider"];
 for _ in 0..6 {
 let now=Instant::now();let mut count=0;
 for _ in 0..100 {for s in q {count+=black_box(kit_core::docs::bundled_search(black_box(s)).unwrap()).matches.len()}}
 println!("{count} {}",now.elapsed().as_micros());
 }
}
