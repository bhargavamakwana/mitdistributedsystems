use std::{collections::HashMap, time::SystemTime};


use anyhow::Result;

use crate::generated::mapreduce::{Task, TaskType};

pub enum TaskStatus {
    UnAssigned,
    Assigned(SystemTime),
    Completed,
}

pub struct MasterTaskMeta {
    pub task: Task,
    pub task_status: TaskStatus
}

pub type MapReduceQueue = HashMap<String, MasterTaskMeta>;


// Task Assigner
pub fn task_assigner(map_queue: &mut MapReduceQueue, reduce_queue: &mut MapReduceQueue) -> Option<Task> {
    let map_task = task_finder(map_queue);
    if map_task.is_some() {
        return map_task;
    }
    
    let maps_completed = !map_queue.is_empty() && map_queue.values().all(|m| matches!(m.task_status, TaskStatus::Completed));
    
    if maps_completed {
        if reduce_queue.is_empty() {
            populate_reduce_tasks(map_queue, reduce_queue);
        }
        return task_finder(reduce_queue);
    }
    
    None // Phase barrier: wait for maps to complete
}

fn populate_reduce_tasks(map_queue: &MapReduceQueue, reduce_queue: &mut MapReduceQueue) {
    let map_ids: Vec<String> = map_queue.keys().cloned().collect();
    let r_reduces = crate::utils::mr::R_REDUCES;
    
    for i in 0..r_reduces {
        let mut paths = vec![];
        for map_id in &map_ids {
            paths.push(format!("mr-{}-{}", map_id, i));
        }
        
        let task_id = i.to_string();
        let task = Task {
            path: paths,
            id: task_id.clone(),
            r#type: TaskType::Reduce as i32,
            n_reduce: r_reduces as i32,
        };
        
        reduce_queue.insert(task_id, MasterTaskMeta {
            task_status: TaskStatus::UnAssigned,
            task
        });
    }
}


// Task Finder
fn task_finder(queue: &mut MapReduceQueue) -> Option<Task> {
    for (_, task) in queue.iter_mut() {
        match task.task_status {
            TaskStatus::UnAssigned => {
                task.task_status = TaskStatus::Assigned(SystemTime::now());
                return Some(task.task.clone());
            },
            TaskStatus::Assigned(t) => {
                let duration = SystemTime::now().duration_since(t).unwrap();
                if duration.as_secs() > 10 {
                    // Speculative Execution: Re-assign the task to a new worker.
                    // We don't unassign it, we just update the Assigned time. Whichever worker finishes first wins.
                    task.task_status = TaskStatus::Assigned(SystemTime::now());
                    return Some(task.task.clone());
                }
            },
            TaskStatus::Completed => continue
        }
    }
    None
}

// Task Updater
pub fn task_updater(
    task: Task, 
    map_queue: &mut MapReduceQueue, 
    reduce_queue: &mut MapReduceQueue
) -> Result<()> {

    let task_type = TaskType::try_from(task.r#type)
        .map_err(|_| anyhow::anyhow!("Invalid task type integer: {}", task.r#type))?;

    match task_type {
        TaskType::Map => {
            // Phase barrier means we NO LONGER push to reduce_queue here!
            if let Some(map_queue_task) = map_queue.get_mut(&task.id) {
                map_queue_task.task_status = TaskStatus::Completed;
            }
        },
        TaskType::Reduce => {
            if let Some(reduce_queue_task) = reduce_queue.get_mut(&task.id) {
                reduce_queue_task.task_status = TaskStatus::Completed;
            }
        }
    }
    
    Ok(())
}

// create initial tasks 
pub fn task_creater(map_queue: &mut MapReduceQueue, task_paths: Vec<String>) {
    let r_reduces = crate::utils::mr::R_REDUCES;
    for (i, path) in task_paths.iter().enumerate() {
        let task_id = i.to_string();
        let task = Task {
            path: vec![path.clone()],
            id: task_id.clone(),
            r#type: TaskType::Map as i32,
            n_reduce: r_reduces as i32,
        };
        let meta_task = MasterTaskMeta {
            task_status: TaskStatus::UnAssigned,
            task
        };

        map_queue.insert(task_id, meta_task);
    }
}  

pub fn is_done(map_queue: &MapReduceQueue, reduce_queue: &MapReduceQueue) -> bool {
    let maps_done = !map_queue.is_empty() && map_queue.values().all(|m| matches!(m.task_status, TaskStatus::Completed));
    let reduces_done = !reduce_queue.is_empty() && reduce_queue.values().all(|m| matches!(m.task_status, TaskStatus::Completed));
    maps_done && reduces_done
}
