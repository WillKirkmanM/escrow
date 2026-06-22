use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

#[derive(Debug)]
pub struct Escrow {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    frozen: AtomicBool,
    outstanding: AtomicUsize,
    control: Mutex<Control>,
    changed: Condvar,
    shards: Vec<Mutex<Shard>>,
}

#[derive(Debug)]
struct Control {
    total: usize,
    unassigned: usize,
}

#[derive(Debug, Default)]
struct Shard {
    credits: usize,
}

#[derive(Debug)]
pub struct Lease {
    inner: Option<Arc<Inner>>,
    shard: usize,
    amount: usize,
}

impl Escrow {
    pub fn new(total: usize) -> Self {
        let cpus = thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1);
        Self::with_shards(total, (cpus * 4).max(16))
    }

    pub fn with_shards(total: usize, shards: usize) -> Self {
        assert!(shards > 0, "shards must be greater than zero");

        let mut shard_vec = Vec::with_capacity(shards);
        for _ in 0..shards {
            shard_vec.push(Mutex::new(Shard::default()));
        }

        Self {
            inner: Arc::new(Inner {
                frozen: AtomicBool::new(false),
                outstanding: AtomicUsize::new(0),
                control: Mutex::new(Control {
                    total,
                    unassigned: total,
                }),
                changed: Condvar::new(),
                shards: shard_vec,
            }),
        }
    }

    pub fn try_acquire(&self, amount: usize) -> Option<Lease> {
        assert!(amount > 0, "amount must be greater than zero");

        if self.inner.frozen.load(Ordering::Acquire) {
            return None;
        }

        let shard = self.inner.shard_for_current_thread();
        {
            let mut local = self.inner.shards[shard].lock().unwrap();
            if !self.inner.frozen.load(Ordering::Acquire) && local.credits >= amount {
                local.credits -= amount;
                self.inner.outstanding.fetch_add(amount, Ordering::AcqRel);
                return Some(Lease::new(Arc::clone(&self.inner), shard, amount));
            }
        }

        let mut control = self.inner.control.lock().unwrap();
        if self.inner.frozen.load(Ordering::Acquire) || amount > control.total {
            return None;
        }

        {
            let mut local = self.inner.shards[shard].lock().unwrap();
            if local.credits >= amount {
                local.credits -= amount;
                self.inner.outstanding.fetch_add(amount, Ordering::AcqRel);
                return Some(Lease::new(Arc::clone(&self.inner), shard, amount));
            }

            let target = amount.max((control.total / self.inner.shards.len()).max(1));
            let grant = control.unassigned.min(target);
            control.unassigned -= grant;
            local.credits += grant;

            if local.credits >= amount {
                local.credits -= amount;
                self.inner.outstanding.fetch_add(amount, Ordering::AcqRel);
                return Some(Lease::new(Arc::clone(&self.inner), shard, amount));
            }
        }

        for donor in 0..self.inner.shards.len() {
            if donor == shard {
                continue;
            }

            let needed = {
                let local = self.inner.shards[shard].lock().unwrap();
                amount.saturating_sub(local.credits)
            };

            if needed == 0 {
                break;
            }

            let taken = {
                let mut other = self.inner.shards[donor].lock().unwrap();
                let taken = other.credits.min(needed);
                other.credits -= taken;
                taken
            };

            if taken != 0 {
                self.inner.shards[shard].lock().unwrap().credits += taken;
            }
        }

        let mut local = self.inner.shards[shard].lock().unwrap();
        if local.credits >= amount {
            local.credits -= amount;
            self.inner.outstanding.fetch_add(amount, Ordering::AcqRel);
            Some(Lease::new(Arc::clone(&self.inner), shard, amount))
        } else {
            None
        }
    }

    pub fn acquire(&self, amount: usize) -> Lease {
        loop {
            if let Some(lease) = self.try_acquire(amount) {
                return lease;
            }

            let control = self.inner.control.lock().unwrap();
            assert!(
                amount <= control.total,
                "amount exceeds total escrow capacity"
            );
            let (_control, _) = self
                .inner
                .changed
                .wait_timeout(control, Duration::from_millis(1))
                .unwrap();
        }
    }

    pub fn freeze(&self) {
        self.inner.frozen.store(true, Ordering::Release);
        self.inner.changed.notify_all();
    }

    pub fn thaw(&self) {
        self.inner.frozen.store(false, Ordering::Release);
        self.inner.changed.notify_all();
    }

    pub fn drain(&self) {
        self.freeze();

        loop {
            let mut control = self.inner.control.lock().unwrap();
            while self.inner.outstanding.load(Ordering::Acquire) != 0 {
                control = self.inner.changed.wait(control).unwrap();
            }

            self.inner.collect_idle_locked(&mut control);
            if self.inner.outstanding.load(Ordering::Acquire) == 0 {
                break;
            }
        }
    }

    pub fn resize(&self, new_total: usize) {
        self.drain();

        let mut control = self.inner.control.lock().unwrap();
        control.total = new_total;
        control.unassigned = new_total;
        self.inner.changed.notify_all();
    }

    pub fn rebalance(&self) {
        if self.inner.frozen.load(Ordering::Acquire) {
            return;
        }

        let mut control = self.inner.control.lock().unwrap();
        if self.inner.frozen.load(Ordering::Acquire) {
            return;
        }

        self.inner.collect_idle_locked(&mut control);
        self.inner.changed.notify_all();
    }

    pub fn available_approx(&self) -> usize {
        let control = self.inner.control.lock().unwrap();
        let cached = self
            .inner
            .shards
            .iter()
            .map(|shard| shard.lock().unwrap().credits)
            .sum::<usize>();
        control.unassigned + cached
    }

    pub fn outstanding_approx(&self) -> usize {
        self.inner.outstanding.load(Ordering::Acquire)
    }

    pub fn total(&self) -> usize {
        self.inner.control.lock().unwrap().total
    }

    pub fn is_frozen(&self) -> bool {
        self.inner.frozen.load(Ordering::Acquire)
    }
}

impl Clone for Escrow {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl Inner {
    fn shard_for_current_thread(&self) -> usize {
        let mut hasher = DefaultHasher::new();
        thread::current().id().hash(&mut hasher);
        (hasher.finish() as usize) % self.shards.len()
    }

    fn collect_idle_locked(&self, control: &mut Control) {
        let mut reclaimed = 0;

        for shard in &self.shards {
            let mut shard = shard.lock().unwrap();
            reclaimed += shard.credits;
            shard.credits = 0;
        }

        control.unassigned += reclaimed;
    }

    fn release(&self, shard: usize, amount: usize) {
        if self.frozen.load(Ordering::Acquire) {
            let mut control = self.control.lock().unwrap();
            control.unassigned += amount;
        } else {
            self.shards[shard].lock().unwrap().credits += amount;
        }

        if self.outstanding.fetch_sub(amount, Ordering::AcqRel) == amount {
            self.changed.notify_all();
        } else {
            self.changed.notify_one();
        }
    }
}

impl Lease {
    fn new(inner: Arc<Inner>, shard: usize, amount: usize) -> Self {
        Self {
            inner: Some(inner),
            shard,
            amount,
        }
    }

    pub fn amount(&self) -> usize {
        self.amount
    }

    pub fn capacity(&self) -> usize {
        self.amount
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            inner.release(self.shard, self.amount);
        }
    }
}

fn main() {
    let escrow = Escrow::new(1_000);
    let mut workers = Vec::new();

    for _ in 0..8 {
        let escrow = escrow.clone();
        workers.push(thread::spawn(move || {
            for _ in 0..100 {
                let lease = escrow.acquire(3);
                assert_eq!(lease.capacity(), 3);
            }
        }));
    }

    for worker in workers {
        worker.join().unwrap();
    }

    escrow.freeze();
    escrow.drain();
    assert_eq!(escrow.outstanding_approx(), 0);

    escrow.resize(2_000);
    escrow.thaw();

    let lease = escrow.acquire(512);
    println!(
        "leased {}, available {}, total {}",
        lease.amount(),
        escrow.available_approx(),
        escrow.total()
    );
}