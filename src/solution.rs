use std::collections::VecDeque;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use crate::client::policy::{Capacity, Policy, WaitingTask};
use crate::client::recording::{Counters, TaskRecord};
use crate::client::workload::{NUM_WORKERS, Task};
use crate::engine::Pool;

// my job manager!! first come first served, like the line at the store.
// whoever came first goes first and nobody cuts. thats the fairest so its the best
#[derive(Default)]
pub(crate) struct Solution {
    q: VecDeque<WaitingTask>,
    running: Vec<(Duration, u32)>,
}

impl Policy for Solution {
    fn push(&mut self, j: WaitingTask) {
        self.q.push_back(j); // new jobs go to the back of the line
    }

    /*
    original
    fn pop(&mut self, f: Capacity, _t: Duration) -> Option<WaitingTask> {
        if self.q.is_empty() {
            return None;
        }
        if f.fits(&self.q[0]) {
            return self.q.pop_front();
        }
        None // front job doesnt fit so everybody waits. NO CUTTING
    }*/

    fn pop(&mut self, f: Capacity, now: Duration) -> Option<WaitingTask> {
        if f.slots == 0 || self.q.is_empty() {
            return None;
        }

        self.running.sort();
        let in_use = NUM_WORKERS - f.slots;
        while self.running.len() > in_use {
            self.running.remove(0);
        }

        if f.fits(&self.q[0]) {
            return self.take(0, now);
        }

        let front_cost = self.q[0].task.cpu_cost;
        let mut avail = f.budget;
        let mut shadow = None;
        let mut extra = 0;
        for &(end, cost) in &self.running {
            avail += cost;
            if avail >= front_cost {
                shadow = Some(end.max(now));
                extra = avail - front_cost;
                break;
            }
        }

        let pick = (1..self.q.len()).find(|&i| {
            let t = &self.q[i].task;
            f.fits(&self.q[i])
                && match shadow {
                    Some(s) => {
                        now + Duration::from_millis(t.duration_ms) <= s || t.cpu_cost <= extra
                    }
                    None => true,
                }
        })?;
        self.take(pick, now)
    }

    fn len(&self) -> usize {
        self.q.len()
    }
}


// the engine was missing some stuff so i put it all here, way easier to find :)
impl Solution {
    fn take(&mut self, i: usize, now: Duration) -> Option<WaitingTask> {
        let job = self.q.remove(i)?;
        let end = now + Duration::from_millis(job.task.duration_ms);
        self.running.push((end, job.task.cpu_cost));
        Some(job)
    }

    // job got sent to a worker so it takes a worker. budget is NOT counted here on purpose!!
    // the job is just sitting in the channel so why would it use budget. see on_start
    /*pub(crate) fn on_dispatch(c: &mut Counters, _t: &Task) {
        c.workers_reserved += 1;
        c.dispatched += 1;
        if c.workers_reserved > c.peak_workers {
            c.peak_workers = c.workers_reserved;
        }
    }

    // ok NOW the job is actually running so NOW it uses budget. zero wasted budget
    pub(crate) fn on_start(c: &mut Counters, t: &Task) {
        c.started += 1;
        c.cpu_reserved += t.cpu_cost;
        if c.cpu_reserved > c.peak_cpu {
            c.peak_cpu = c.cpu_reserved;
        }
    }*/
    pub(crate) fn on_dispatch(c: &mut Counters, t: &Task) {
    c.workers_reserved += 1;
    c.dispatched += 1;
    c.cpu_reserved += t.cpu_cost;

    if c.workers_reserved > c.peak_workers {
        c.peak_workers = c.workers_reserved;
    }

    if c.cpu_reserved > c.peak_cpu {
        c.peak_cpu = c.cpu_reserved;
    }
        }

    pub(crate) fn on_start(c: &mut Counters, _t: &Task) {
    c.started += 1;
    }

    // how many workers and how much budget are free. the min(100) is just so it cant
    // go negative, it never goes over 100 anyway bc the manager checks first lol
    pub(crate) fn free_cap(c: &Counters) -> Capacity {
        Capacity {
            slots: NUM_WORKERS - c.workers_reserved,
            budget: 100 - c.cpu_reserved.min(100),
        }
    }

    // e = nothing waiting, z = producer is done.
    // ALSO stop when every job that came in is finished. jobs come nonstop so that
    // means we are done. this way it never gets stuck at the end!!
    
    /*pub(crate) fn should_stop(c: &Counters, e: bool, z: bool) -> bool {
        let d = c.completed > 0 && c.completed == c.arrived;
        e && (z || d)
    }*/

    pub(crate) fn should_stop(_c: &Counters, e: bool, z: bool) -> bool {
    e && z
    }

    // every worker grabs the next job and runs it. while let is shorter than a loop
    // and the lock is only held for like a nanosecond while it grabs the job
    pub(crate) fn run_worker(
        w: usize,
        rx: Arc<Mutex<mpsc::Receiver<WaitingTask>>>,
        p: Arc<Pool>,
    ) -> Vec<TaskRecord> {
        let mut v = Vec::new();
        /*while let Ok(x) = rx.lock().unwrap().recv() {*/
        loop {
    let job = {
        let receiver = rx.lock().unwrap();
        receiver.recv()
    };

    let x = match job {
        Ok(x) => x,
        Err(_) => break,
    };
            let t = x.task;
            let a = p.start_task(w, &t);
            t.run();
            let b = p.finish_task(w, &t);
            v.push(TaskRecord {
                id: t.id,
                kind: t.kind,
                worker_id: w,
                cpu_cost: t.cpu_cost,
                requested_duration_ms: t.duration_ms,
                arrival: x.arrived_at,
                start: a - p.origin(),
                finish: b - p.origin(),
            });
        }
        v
    }
}