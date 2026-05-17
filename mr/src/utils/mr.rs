use anyhow::{Context, Result};
use glob::glob;
use std::{io::{BufWriter, Write}, vec::Vec};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use uuid::Uuid;

use crate::{mrapps::base::{MapOutput, ReduceOutput}};

pub const R_REDUCES: usize = 10;

pub fn get_files(reg: &str) -> Vec<String> {
    let mut res = vec![];
    for entry in glob(reg).expect("Should provide list of files if available") {
        match entry {
            Ok(path) => res.push(path.to_string_lossy().to_string()),
            Err(e) => println!("{:?}", e),
        }
    }
    res
}

pub fn write_map_output_to_file(name: &str, output: MapOutput, n_reduce: usize) -> Result<()> {
    let mut files = vec![];
    let mut temp_paths = vec![];
    let mut final_paths = vec![];
    
    for i in 0..n_reduce {
        let final_path = format!("mr-{}-{}", name, i);
        let temp_path = format!("{}-{}", final_path, Uuid::new_v4());
        
        let file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&temp_path)
            .with_context(|| format!("Failed to open file at path {}", temp_path))?;
            
        files.push(BufWriter::new(file));
        temp_paths.push(temp_path);
        final_paths.push(final_path);
    }

    for (k, v) in output {
        let mut hasher = DefaultHasher::new();
        k.hash(&mut hasher);
        let reduce_id = (hasher.finish() as usize) % n_reduce;
        
        writeln!(files[reduce_id], "{} {}", k, v)?;
    }

    for mut writer in files {
        writer.flush()?;
    }
    
    // Atomically rename all files now that writing is complete
    for i in 0..n_reduce {
        std::fs::rename(&temp_paths[i], &final_paths[i])?;
    }

    Ok(())
}

pub fn write_reduce_output_to_file(name: &str, outputs: Vec<ReduceOutput>) -> Result<()> {
    let final_path = format!("mr-out-{}", name);
    let temp_path = format!("{}-{}", final_path, Uuid::new_v4());
    
    let file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&temp_path)
        .with_context(|| format!("Failed to open file at path {}", temp_path))?;

    let mut writer = BufWriter::new(file);
    
    for (k, v) in outputs {
        writeln!(writer, "{} {}", k, v)
            .with_context(|| format!("Unable to write to file {} {}", k, v))?;
    }

    writer.flush()?;
    
    // Atomically rename
    std::fs::rename(&temp_path, &final_path)?;
    
    Ok(())
}



#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_get_files_success() {
        let example_path: &str = "/home/bhargav/Public/mit_6_5840/mitdistributedsystems/mr/*.toml";

        let res = get_files(example_path);

        println!("result obtained {:?}", res);
        assert_eq!(res.len(), 1);
    }

    #[test]
    fn test_write_map_output() -> Result<()> {
        let name = "test_map.txt";
        let output = vec![("key1".to_string(), "val1".to_string())];

        write_map_output_to_file(name, output)?;

        let content = std::fs::read_to_string(format!("{}{}", MAP_BASE_PATH, name))?;
        assert_eq!(content.trim(), "key1 val1");

        std::fs::remove_file(format!("{}{}", MAP_BASE_PATH, name))?;
        Ok(())
    }

    #[test]
    fn test_write_reduce_output() -> Result<()> {
        let name = "test_reduce.txt";
        let output = ("key1".to_string(), vec!["val1".to_string(), "val2".to_string()]);

        write_reduce_output_to_file(name, output)?;

        let content = std::fs::read_to_string(format!("{}{}", REDUCE_BASE_PATH, name))?;
        assert_eq!(content.trim(), "key1 [\"val1\", \"val2\"]");

        std::fs::remove_file(format!("{}{}", REDUCE_BASE_PATH, name))?;
        Ok(())
    }
}
