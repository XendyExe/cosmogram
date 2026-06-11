use rayon::iter::ParallelIterator;
use std::path::Path;
use rayon::prelude::IntoParallelRefIterator;
use cosmogram::Cosmogram;

fn main() {
    let save_path = Path::new("./data/");
    let logger = Cosmogram::new(&save_path);
    // logger.ships.par_iter().for_each(|ship| {
    //     for v in ship.values() {
    //         for item in &v.items {
    //             if item.0 == 405 {
    //                 println!("{} {}: found slug {}", v.hex, v.hex_lz, v.time);
    //             }
    //         }
    //     }
    // })
    logger.trans.par_iter().for_each(|trans| {
        for t in trans {
            if t.item == 402 {
                println!("{}", t.item);
            }
        }
    })
    // let search_ship = "447DDF";
    // let result = logger.get_transfer_item_count_by_src_hex(search_ship, 252, None, None);
    // println!("trans: {}", logger.trans.iter().map(|v| v.len()).sum::<usize>());
    // println!("ships: {}", logger.ships.len());
    // println!("ship_names: {}", logger.ship_names.len());
    // logger.print_memory_usage();
    // println!("{}", result.table);
    // println!("Fetched and converted {} logs from {} total logs in {} ms", result.result_logs, result.total_logs, result.search_time * 1000.0);
    // println!("Created a neat chart in {} ms", result.table_time * 1000.0);
    // println!("Found top in {} ms", result.top_time * 1000.0);
    // println!("Top 10 most transfered: ");
    // for (ship_name, flux) in result.top {
    //     println!("{}: {}", ship_name, flux);
    // }
}
