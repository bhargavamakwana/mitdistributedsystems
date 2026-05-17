use crate::mrapps::base::MapReduce;

pub struct WordCount;

impl MapReduce for WordCount {
    fn map(_key: &str, values: &str) -> Vec<(String, String)> {
        let mut res = vec![];

        // 1. split_whitespace automatically handles spaces, tabs, and newlines
        for token in values.split_whitespace() {
            // 2. Normalize to lowercase so "Chill" and "chill" merge
            let word: String = token
                .chars()
                .filter(|c| c.is_alphanumeric())
                .collect::<String>()
                .to_lowercase(); 

            // 3. Skip empty strings caused by single punctuation elements (e.g., ".", "--")
            if !word.is_empty() {
                res.push((word, "1".to_string()));
            }
        }
        res
    }
    
    fn reduce(key: &str, values: Vec<&str>) -> (String, String) {
        let mut count: usize = 0;
        
        for val in values {
            // Use safe matching instead of unwrap to protect the cluster worker from crashing
            if let Ok(num) = val.parse::<usize>() {
                count += num;
            }
        }
        
        (key.to_string(), count.to_string())
    }
}
