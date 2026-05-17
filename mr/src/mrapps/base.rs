pub type MapOutput = Vec<(String, String)>;
pub type ReduceOutput = (String, String);

pub trait MapReduce {
    fn map(key: &str, values: &str) -> MapOutput;
    fn reduce(key: &str, values: Vec<&str>) -> ReduceOutput;
}
