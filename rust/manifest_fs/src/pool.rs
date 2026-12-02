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
        // The completion state is shared, as std::thread::scope's: a job's
        // last touches (the count's unlock and wake-up) are on memory it
        // co-owns, not on this frame, which may be gone by then.
        let done = Arc::new(Done {
            left: Mutex::new(items.len()),
            all: Condvar::new(),
            results: items.iter().map(|_| Mutex::new(None)).collect(),
        });
        let f = &f;
        for (i, item) in items.into_iter().enumerate() {
            let done = done.clone();
            // The borrows (`f`, `item`) live only in `task`: its call has
            // returned and freed it before the job touches the count, so no
            // frame still running holds them once the caller may return.
            let task: Box<dyn FnOnce() -> R + Send + '_> = Box::new(move || f(item));
            let job: Box<dyn FnOnce() + Send + '_> = Box::new(move || {
                let result = catch_unwind(AssertUnwindSafe(task));
                // From here the job touches only `done` (and drops its own
                // Arc of it).
                *lock(&done.results[i]) = Some(result);
                let mut left = lock(&done.left);
                *left -= 1;
                if *left == 0 {
                    done.all.notify_all();
                }
            });
            // SAFETY: the job's `task` borrows `f`, and `item` and its
            // result may borrow what the caller lent; `task` has returned
            // and been freed before the job records its result and
            // decrements `left`. This function
            // returns only once `left` is zero, and it takes every result
            // out of `done` first, so nothing borrowed is reachable from
            // `done` (which may outlive this frame) or from a job after it
            // returns. A job cannot be dropped unrun: the pool's threads
            // exit only once their queue is empty, and this borrow of
            // `self` keeps the pool alive meanwhile.
            let job: Job = unsafe { std::mem::transmute(job) };
            self.push(job);
        }
        let mut left = lock(&done.left);
        while *left > 0 {
            left = done.all.wait(left).unwrap_or_else(PoisonError::into_inner);
        }
        drop(left);
        let mut panic = None;
        let out: Vec<R> = done
            .results
            .iter()
            .filter_map(|r| match lock(r).take() {
                Some(Ok(r)) => Some(r),
                Some(Err(payload)) => {
                    // A payload's drop may itself panic: re-raise the first,
                    // leak any other.
                    match panic {
                        None => panic = Some(payload),
                        Some(_) => std::mem::forget(payload),
                    }
                    None
                }
                None => unreachable!("every job ran"),
            })
            .collect();
        if let Some(payload) = panic {
            resume_unwind(payload);
        }
        out
    }
}

struct Done<R> {
    left: Mutex<usize>,
    all: Condvar,
    results: Vec<Mutex<Option<thread::Result<R>>>>,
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
        // A panicking job must not take the thread with it, nor a panic
        // payload whose drop panics: it is leaked.
        if let Err(payload) = catch_unwind(AssertUnwindSafe(job)) {
            std::mem::forget(payload);
        }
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
    fn many_short_run_alls_end_cleanly() {
        // The caller often returns while the last job is still in its
        // wake-up; its completion state must outlive the caller's frame.
        let pool = Pool::new("test", 4).unwrap();
        for round in 0..20_000usize {
            let items: Vec<usize> = (0..2 + round % 3).collect();
            let local = round;
            let out = pool.run_all(items, |i| i + local);
            assert_eq!(out[0], round);
        }
    }

    /// A panic payload whose drop panics too.
    struct Bomb;

    impl Drop for Bomb {
        fn drop(&mut self) {
            if !thread::panicking() {
                panic!("payload drop");
            }
        }
    }

    #[test]
    fn a_payload_whose_drop_panics_kills_no_thread() {
        let pool = Pool::new("test", 2).unwrap();
        for _ in 0..4 {
            pool.spawn(|| std::panic::panic_any(Bomb));
        }
        let result = catch_unwind(AssertUnwindSafe(|| {
            pool.run_all((0..4).collect(), |i: usize| {
                if i % 2 == 0 {
                    std::panic::panic_any(Bomb);
                }
            })
        }));
        // The first payload comes back; the second was leaked.
        let payload = result.unwrap_err();
        assert!(payload.is::<Bomb>());
        std::mem::forget(payload);
        // Both threads are alive: each call waits for the other.
        let both = std::sync::Barrier::new(2);
        pool.run_all(vec![0, 1], |_: i32| {
            both.wait();
        });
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
