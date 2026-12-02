// SPDX-License-Identifier: Apache-2.0
//! A fixed set of threads taking jobs from one FIFO queue, as Python's
//! ThreadPoolExecutor. Idle threads block on a condition variable: file
//! I/O blocks in the kernel, and work stealing (rayon) spins idle threads
//! and runs the newest split work first, which delays older batches.

use std::collections::VecDeque;
use std::io;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread;

type Job = Box<dyn FnOnce() + Send + 'static>;

#[derive(Default)]
struct Queue {
    jobs: Mutex<(VecDeque<Job>, bool)>,
    ready: Condvar,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // Jobs run outside the locks and under catch_unwind: no poisoning
    // leaves a half-updated queue or count.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

pub struct Pool {
    queue: Arc<Queue>,
}

impl Pool {
    pub fn new(name: &str, threads: usize) -> io::Result<Self> {
        let queue = Arc::new(Queue::default());
        let pool = Self { queue };
        for i in 0..threads.max(1) {
            let queue = pool.queue.clone();
            // On an error, dropping the pool stops the threads started.
            thread::Builder::new()
                .name(format!("manifest-fs-{name}-{i}"))
                .spawn(move || work(&queue))?;
        }
        Ok(pool)
    }

    pub fn spawn(&self, job: impl FnOnce() + Send + 'static) {
        self.push(Box::new(job));
    }

    fn push(&self, job: Job) {
        lock(&self.queue.jobs).0.push_back(job);
        self.queue.ready.notify_one();
    }

    /// `f` over `items` on the pool's threads, results in order. Returns
    /// once every call has ended (a panic is raised again here, after
    /// all ended). One item runs on the caller's thread.
    pub fn run_all<T: Send, R: Send>(&self, items: Vec<T>, f: impl Fn(T) -> R + Sync) -> Vec<R> {
        if items.len() <= 1 {
            return items.into_iter().map(f).collect();
        }
        let results: Vec<Mutex<Option<thread::Result<R>>>> =
            items.iter().map(|_| Mutex::new(None)).collect();
        let left = (Mutex::new(items.len()), Condvar::new());
        {
            let (f, results, left) = (&f, &results, &left);
            for (i, item) in items.into_iter().enumerate() {
                let job: Box<dyn FnOnce() + Send + '_> = Box::new(move || {
                    let result = catch_unwind(AssertUnwindSafe(|| f(item)));
                    *lock(&results[i]) = Some(result);
                    // The last use of the borrowed state: the caller returns
                    // only once the count it guards reaches zero.
                    let mut n = lock(&left.0);
                    *n -= 1;
                    if *n == 0 {
                        left.1.notify_all();
                    }
                });
                // SAFETY: the job borrows `f`, `results` and `left`, which
                // live until this function returns. It returns only after
                // every job decremented `left` (below), the job's last use
                // of them; a job cannot be dropped unrun, as the pool's
                // threads exit only once their queue is empty, and this
                // borrow of `self` keeps the pool alive meanwhile.
                let job: Job = unsafe { std::mem::transmute(job) };
                self.push(job);
            }
            let mut n = lock(&left.0);
            while *n > 0 {
                n = left.1.wait(n).unwrap_or_else(PoisonError::into_inner);
            }
        }
        results
            .into_iter()
            .map(
                |r| match r.into_inner().unwrap_or_else(PoisonError::into_inner) {
                    Some(Ok(r)) => r,
                    Some(Err(panic)) => resume_unwind(panic),
                    None => unreachable!("every job ran"),
                },
            )
            .collect()
    }
}

impl Drop for Pool {
    /// The threads finish the queued jobs, then exit; a thread blocked in
    /// a job is not waited for.
    fn drop(&mut self) {
        lock(&self.queue.jobs).1 = true;
        self.queue.ready.notify_all();
    }
}

fn work(queue: &Queue) {
    loop {
        let job = {
            let mut jobs = lock(&queue.jobs);
            loop {
                if let Some(job) = jobs.0.pop_front() {
                    break job;
                }
                if jobs.1 {
                    return;
                }
                jobs = queue
                    .ready
                    .wait(jobs)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        };
        // A panicking job must not take the thread with it.
        let _ = catch_unwind(AssertUnwindSafe(job));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    #[test]
    fn run_all_returns_results_in_order_after_every_call() {
        let pool = Pool::new("test", 3).unwrap();
        let running = AtomicUsize::new(0);
        let out = pool.run_all((0..50).collect(), |i: usize| {
            running.fetch_add(1, SeqCst);
            thread::sleep(std::time::Duration::from_millis(1));
            running.fetch_sub(1, SeqCst);
            i * 2
        });
        assert_eq!(out, (0..50).map(|i| i * 2).collect::<Vec<_>>());
        assert_eq!(running.load(SeqCst), 0);
    }

    #[test]
    fn a_panicking_call_is_raised_after_all_ended_and_the_pool_survives() {
        let pool = Pool::new("test", 2).unwrap();
        let ended = AtomicUsize::new(0);
        let result = catch_unwind(AssertUnwindSafe(|| {
            pool.run_all((0..8).collect(), |i: usize| {
                thread::sleep(std::time::Duration::from_millis(2));
                ended.fetch_add(1, SeqCst);
                assert_ne!(i, 3);
            })
        }));
        assert!(result.is_err());
        assert_eq!(ended.load(SeqCst), 8);
        assert_eq!(pool.run_all(vec![1, 2], |i: i32| i + 1), vec![2, 3]);
        let (send, recv) = std::sync::mpsc::channel();
        pool.spawn(move || send.send(7).unwrap());
        assert_eq!(recv.recv().unwrap(), 7);
    }
}
