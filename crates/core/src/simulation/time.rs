//! Time abstraction layer for deterministic simulation.
//!
//! This module provides:
//! - `TimeSource` trait for abstracting time operations
//! - `RealTime` implementation delegating to tokio
//! - `VirtualTime` implementation for deterministic simulation
//!
//! # Turmoil Integration
//!
//! For fully deterministic simulation testing, use Turmoil which provides
//! deterministic task scheduling. VirtualTime handles time progression while
//! Turmoil ensures deterministic async execution order.
//!
//! See `crates/core/src/node/testing_impl/turmoil_runner.rs` for Turmoil usage.

use std::{future::Future, pin::Pin, time::Duration};

use std::{
    cmp::Ordering,
    collections::{BinaryHeap, HashMap},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering as AtomicOrdering},
    },
    task::{Context, Poll, Waker},
};

/// Unique identifier for a wakeup registration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WakeupId(u64);

impl WakeupId {
    fn new(id: u64) -> Self {
        Self(id)
    }
}

impl WakeupId {
    /// Returns the inner ID value.
    pub fn as_u64(&self) -> u64 {
        self.0
    }
}

/// A pending wakeup in the virtual time system.
#[derive(Debug)]
pub struct Wakeup {
    /// When this wakeup should fire (virtual nanoseconds since epoch)
    pub deadline: u64,
    /// Unique ID for ordering ties
    pub id: WakeupId,
    /// Waker to notify when deadline is reached
    #[allow(dead_code)]
    waker: Option<Waker>,
}

impl Wakeup {
    fn new(deadline: u64, id: WakeupId) -> Self {
        Self {
            deadline,
            id,
            waker: None,
        }
    }
}

impl PartialEq for Wakeup {
    fn eq(&self, other: &Self) -> bool {
        self.deadline == other.deadline && self.id == other.id
    }
}

impl Eq for Wakeup {}

impl PartialOrd for Wakeup {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Wakeup {
    fn cmp(&self, other: &Self) -> Ordering {
        // Min-heap: reverse ordering so smallest deadline comes first
        // Ties broken by registration order (smaller ID = earlier registration)
        match other.deadline.cmp(&self.deadline) {
            Ordering::Equal => other.id.0.cmp(&self.id.0),
            ord @ Ordering::Less | ord @ Ordering::Greater => ord,
        }
    }
}

/// Abstraction over time operations supporting both real and virtual time.
///
/// This trait allows code to be written once and run in both production
/// (with real time) and simulation (with virtual time) contexts.
pub trait TimeSource: Send + Sync + Clone + 'static {
    /// Returns the current time as nanoseconds since an arbitrary epoch.
    fn now_nanos(&self) -> u64;

    /// Returns the current time as a Duration since an arbitrary epoch.
    fn now(&self) -> Duration {
        Duration::from_nanos(self.now_nanos())
    }

    /// Creates a future that completes after the given duration.
    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>>;

    /// Creates a future that completes when the deadline is reached or returns
    /// immediately if the deadline has passed.
    fn sleep_until(&self, deadline_nanos: u64) -> Pin<Box<dyn Future<Output = ()> + Send>>;

    /// Like [`sleep`](Self::sleep), but dropping the future before it fires
    /// leaves nothing behind on the clock.
    ///
    /// `VirtualTime`'s plain `sleep` keeps its wakeup in the pending set until
    /// the deadline passes even when the future is dropped, and simulations
    /// rely on that when advancing time, so it cannot change. Use this for a
    /// timer that is usually dropped early (a timeout around a send). The
    /// default is `sleep`, which is right for clocks with no such record.
    fn sleep_cancelable(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        self.sleep(duration)
    }

    /// Like [`sleep_until`](Self::sleep_until), but dropping the future before
    /// it fires leaves nothing behind on the clock.
    ///
    /// Prefer this over computing `deadline - now` and calling
    /// [`sleep_cancelable`](Self::sleep_cancelable), which has a TOCTOU window
    /// if the clock advances between reading `now_nanos()` and registering the
    /// sleep.
    fn sleep_until_cancelable(
        &self,
        deadline_nanos: u64,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        self.sleep_until(deadline_nanos)
    }

    /// Wraps a future with a timeout, returning None if the timeout expires.
    fn timeout<F, T>(
        &self,
        duration: Duration,
        future: F,
    ) -> Pin<Box<dyn Future<Output = Option<T>> + Send>>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static;

    /// Returns the duration after which an idle connection should be considered dead.
    ///
    /// VirtualTime uses a very long timeout (1 hour) to avoid premature disconnections
    /// when time is advanced rapidly by auto-advance tasks. RealTime uses the standard
    /// 120 seconds.
    fn connection_idle_timeout(&self) -> Duration {
        Duration::from_secs(120) // default for RealTime
    }

    /// Returns whether keepalive pings should be enabled for connections using this time source.
    ///
    /// VirtualTime returns `false` because:
    /// 1. The interaction between auto-advance and keepalive timing causes spurious failures
    /// 2. Aborting the keepalive task with VirtualTime causes hangs (abort() + VirtualSleep issue)
    /// 3. Keepalive is meaningless for simulated connections anyway
    ///
    /// See issue #2695 for details.
    fn supports_keepalive(&self) -> bool {
        true // default for RealTime
    }
}

/// Real-time implementation that delegates to tokio.
///
/// Uses `tokio::time::Instant` for time tracking to ensure consistency with
/// `tokio::time::sleep()`. This is important for tests using `start_paused = true`
/// where tokio's virtual time is used - using `std::time::Instant` would cause
/// timing loops to run much longer than expected because wall-clock time doesn't
/// advance with paused tokio time.
#[derive(Clone)]
pub struct RealTime {
    epoch: tokio::time::Instant,
}

impl Default for RealTime {
    fn default() -> Self {
        Self::new()
    }
}

impl RealTime {
    pub fn new() -> Self {
        Self {
            epoch: tokio::time::Instant::now(),
        }
    }
}

impl TimeSource for RealTime {
    fn now_nanos(&self) -> u64 {
        self.epoch.elapsed().as_nanos() as u64
    }

    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(tokio::time::sleep(duration))
    }

    fn sleep_until(&self, deadline_nanos: u64) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        if deadline_nanos <= self.now_nanos() {
            Box::pin(std::future::ready(()))
        } else if let Some(target) = self.epoch.checked_add(Duration::from_nanos(deadline_nanos)) {
            Box::pin(tokio::time::sleep_until(target))
        } else {
            let duration = Duration::from_nanos(deadline_nanos.saturating_sub(self.now_nanos()));
            Box::pin(tokio::time::sleep(duration))
        }
    }

    fn timeout<F, T>(
        &self,
        duration: Duration,
        future: F,
    ) -> Pin<Box<dyn Future<Output = Option<T>> + Send>>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        Box::pin(async move { tokio::time::timeout(duration, future).await.ok() })
    }

    /// Disable keepalive when `SimulationTransportOpt` is enabled.
    ///
    /// The direct runner uses `RealTime` (with `start_paused(true)`) rather than
    /// `VirtualTime` for connections, so keepalive is enabled by default. But in
    /// large-scale simulations, connections never actually drop, and 15K keepalive
    /// tasks pinging every 5 seconds creates enormous scheduling overhead.
    ///
    /// This is opt-in via `SimulationTransportOpt::enable()` so that tests which
    /// need keepalive behavior (e.g., connection timeout tests) can leave it off.
    fn supports_keepalive(&self) -> bool {
        !crate::config::SimulationTransportOpt::is_enabled()
    }

    /// Use a very long idle timeout in simulation mode.
    ///
    /// In `start_paused(true)` mode, virtual time can jump past 120s when
    /// tasks await `spawn_blocking` (WASM execution), triggering false timeouts
    /// even with keepalive enabled. This affects ALL simulation sizes, not just
    /// large ones with `SimulationTransportOpt` enabled.
    fn connection_idle_timeout(&self) -> Duration {
        if crate::config::SimulationIdleTimeout::is_enabled() {
            Duration::from_secs(86400) // 24 hours — matches VirtualTime
        } else {
            Duration::from_secs(120) // production default
        }
    }
}

// ============================================================================
// Standard VirtualTime implementation (non-MadSim)
// ============================================================================
//
// This implementation provides manual time control via advance() methods.
// Used when running tests without MadSim deterministic runtime.

/// Internal state for virtual time, shared across clones.
#[derive(Debug)]
struct VirtualTimeState {
    /// Current virtual time in nanoseconds
    current_nanos: AtomicU64,
    /// Counter for generating unique wakeup IDs
    next_wakeup_id: AtomicU64,
    /// Pending wakeups and the wakers waiting on them.
    pending_wakeups: Mutex<WakeupQueue>,
}

/// Pending wakeups: a min-heap by deadline (then by ID) for the order they
/// fire in, and a map of the IDs still pending to the waker waiting on each,
/// so checking, polling and cancelling one wakeup is O(1) whatever the number
/// pending. A cancelled wakeup leaves its heap entry behind until it reaches
/// the top or the heap is compacted, so cancelling never rebuilds the heap.
///
/// Every lookup used to scan the heap or a waker list, and a cancelled sleep
/// rebuilt the heap: with thousands of QUIC timers pending in a simulation,
/// that made each step quadratic and native-connect simulations several times
/// slower than legacy-UDP ones.
#[derive(Debug, Default)]
struct WakeupQueue {
    /// Every pending wakeup, plus cancelled ones not yet removed.
    heap: BinaryHeap<Wakeup>,
    /// The wakeups still pending, each with the waker of its last poll.
    live: HashMap<WakeupId, Option<Waker>>,
}

impl WakeupQueue {
    fn push(&mut self, wakeup: Wakeup) {
        self.live.insert(wakeup.id, None);
        self.heap.push(wakeup);
    }

    fn len(&self) -> usize {
        self.live.len()
    }

    fn is_pending(&self, id: WakeupId) -> bool {
        self.live.contains_key(&id)
    }

    /// Drops cancelled entries from the top of the heap.
    fn skip_cancelled(&mut self) {
        while let Some(top) = self.heap.peek() {
            if self.live.contains_key(&top.id) {
                return;
            }
            self.heap.pop();
        }
    }

    fn next_deadline(&mut self) -> Option<u64> {
        self.skip_cancelled();
        self.heap.peek().map(|w| w.deadline)
    }

    /// Removes every wakeup due at `target`, in firing order, recording its
    /// ID and taking its waker.
    fn pop_due(&mut self, target: u64, triggered: &mut Vec<WakeupId>, wakers: &mut Vec<Waker>) {
        loop {
            self.skip_cancelled();
            match self.heap.peek() {
                Some(wakeup) if wakeup.deadline <= target => {}
                Some(_) | None => return,
            }
            let Some(wakeup) = self.heap.pop() else {
                return;
            };
            triggered.push(wakeup.id);
            if let Some(Some(waker)) = self.live.remove(&wakeup.id) {
                wakers.push(waker);
            }
        }
    }

    /// Records `waker` for `id` if it is still pending. `None` if it is not;
    /// otherwise the waker it replaced, if any, for the caller to drop after
    /// releasing the lock (a waker's drop can run arbitrary code).
    fn register_waker(&mut self, id: WakeupId, waker: &Waker) -> Option<Option<Waker>> {
        let slot = self.live.get_mut(&id)?;
        match slot {
            Some(existing) if existing.will_wake(waker) => Some(None),
            Some(_) | None => Some(slot.replace(waker.clone())),
        }
    }

    /// Removes `id` and its waker, if pending. Its heap entry stays until it
    /// reaches the top, or until cancelled entries outnumber pending ones,
    /// when the heap is compacted (amortised O(1) per cancel).
    /// Returns the removed waker, if any, for the caller to drop after
    /// releasing the lock, as [`Self::register_waker`] does.
    fn cancel(&mut self, id: WakeupId) -> Option<Waker> {
        let waker = self.live.remove(&id)?;
        let cancelled = self.heap.len() - self.live.len();
        if cancelled > 64 && cancelled > self.live.len() {
            let live = &self.live;
            self.heap.retain(|w| live.contains_key(&w.id));
        }
        waker
    }

    /// The pending wakeups, cancelled ones left out. Tests only.
    #[cfg(test)]
    fn iter(&self) -> impl Iterator<Item = &Wakeup> {
        self.heap.iter().filter(|w| self.live.contains_key(&w.id))
    }
}

/// Virtual time implementation for deterministic simulation.
///
/// Time only advances when explicitly stepped via `advance()` or `advance_to()`.
/// All sleep operations register wakeups that are processed in deterministic order.
///
/// # Determinism Guarantees
///
/// - Wakeups at the same deadline are processed in registration order (FIFO)
/// - No wall-clock time dependency
/// - Identical seeds produce identical wakeup sequences
#[derive(Clone)]
pub struct VirtualTime {
    state: Arc<VirtualTimeState>,
}

impl Default for VirtualTime {
    fn default() -> Self {
        Self::new()
    }
}

impl VirtualTime {
    /// Creates a new virtual time starting at 0.
    pub fn new() -> Self {
        Self::with_initial_time(0)
    }

    /// Creates a new virtual time starting at the given nanoseconds.
    pub fn with_initial_time(initial_nanos: u64) -> Self {
        Self {
            state: Arc::new(VirtualTimeState {
                current_nanos: AtomicU64::new(initial_nanos),
                next_wakeup_id: AtomicU64::new(0),
                pending_wakeups: Mutex::new(WakeupQueue::default()),
            }),
        }
    }

    /// Returns the number of pending wakeups.
    pub fn pending_wakeup_count(&self) -> usize {
        self.state.pending_wakeups.lock().unwrap().len()
    }

    /// Advances time by the given duration, waking all expired futures.
    ///
    /// Returns the list of wakeup IDs that were triggered, in order.
    pub fn advance(&self, duration: Duration) -> Vec<WakeupId> {
        let new_time = self
            .state
            .current_nanos
            .load(AtomicOrdering::SeqCst)
            .saturating_add(duration.as_nanos() as u64);
        self.advance_to(new_time)
    }

    /// Advances time to the given absolute nanoseconds, waking all expired futures.
    ///
    /// Returns the list of wakeup IDs that were triggered, in order.
    pub fn advance_to(&self, target_nanos: u64) -> Vec<WakeupId> {
        // One atomic step, so two threads advancing at once cannot move the
        // clock backwards (a load then a store could store the smaller
        // target last). The time is stored before `pending_wakeups` is taken
        // below, which `register_future_wakeup` relies on.
        let previous = self
            .state
            .current_nanos
            .fetch_max(target_nanos, AtomicOrdering::SeqCst);
        if target_nanos <= previous {
            return Vec::new();
        }

        let mut triggered = Vec::new();
        let mut wakers_to_wake = Vec::new();

        {
            // Pop all wakeups that have expired, with their wakers
            self.state.pending_wakeups.lock().unwrap().pop_due(
                target_nanos,
                &mut triggered,
                &mut wakers_to_wake,
            );
        }

        // Wake all expired futures outside the lock
        for waker in wakers_to_wake {
            waker.wake();
        }

        triggered
    }

    /// Advances to the next pending wakeup, if any.
    ///
    /// Returns the triggered wakeup ID and the time it was scheduled for, or None if no wakeups are pending.
    pub fn advance_to_next_wakeup(&self) -> Option<(WakeupId, u64)> {
        let next_deadline = self.state.pending_wakeups.lock().unwrap().next_deadline();

        if let Some(deadline) = next_deadline {
            let triggered = self.advance_to(deadline);
            if let Some(id) = triggered.first() {
                return Some((*id, deadline));
            }
        }
        None
    }

    /// Returns the deadline of the next pending wakeup, if any.
    pub fn next_wakeup_deadline(&self) -> Option<u64> {
        self.state.pending_wakeups.lock().unwrap().next_deadline()
    }

    /// Registers a wakeup and returns its ID, whatever its deadline. Tests
    /// only; sleeps use [`Self::register_future_wakeup`].
    #[cfg(test)]
    fn register_wakeup(&self, deadline: u64) -> WakeupId {
        let id = WakeupId::new(
            self.state
                .next_wakeup_id
                .fetch_add(1, AtomicOrdering::SeqCst),
        );
        let wakeup = Wakeup::new(deadline, id);

        self.state.pending_wakeups.lock().unwrap().push(wakeup);
        id
    }

    /// Registers a wakeup for `deadline` if it is still in the future, and
    /// returns its ID; `None` if the clock has already reached it.
    ///
    /// The check and the push are one step under the `pending_wakeups` lock.
    /// [`Self::advance_to`] stores the new time before it takes that lock to
    /// pop expired wakeups, so a registration either sees the new time (and
    /// registers nothing) or is pushed before the pop (and is popped). Checked
    /// outside the lock, a thread that read the time just before another
    /// thread's advance could push a wakeup the advance had already passed:
    /// its deadline is then at or before the current time, which no later
    /// `advance_to` pops, so the sleep never ends and
    /// [`Self::advance_to_next_wakeup`] stops at it for good (#6220).
    fn register_future_wakeup(&self, deadline: u64) -> Option<WakeupId> {
        let mut pending = self.state.pending_wakeups.lock().unwrap();
        if deadline <= self.state.current_nanos.load(AtomicOrdering::SeqCst) {
            return None;
        }
        let id = WakeupId::new(
            self.state
                .next_wakeup_id
                .fetch_add(1, AtomicOrdering::SeqCst),
        );
        pending.push(Wakeup::new(deadline, id));
        Some(id)
    }

    /// Registers a waker for a wakeup ID.
    #[allow(dead_code)]
    fn register_waker(&self, id: WakeupId, waker: Waker) {
        let replaced = self
            .state
            .pending_wakeups
            .lock()
            .unwrap()
            .register_waker(id, &waker);
        drop(replaced);
    }

    /// Checks if a wakeup has been triggered (no longer pending).
    #[allow(dead_code)]
    fn is_wakeup_triggered(&self, id: WakeupId) -> bool {
        !self.state.pending_wakeups.lock().unwrap().is_pending(id)
    }

    /// Trigger all wakeups that have expired (deadline <= current time).
    ///
    /// This is useful when wakeups may have been registered with deadlines at or
    /// before the current time, or when time was advanced without triggering wakeups.
    ///
    /// Returns the list of triggered wakeup IDs.
    pub fn trigger_expired(&self) -> Vec<WakeupId> {
        let current = self.now_nanos();
        let mut triggered = Vec::new();
        let mut wakers_to_wake = Vec::new();

        {
            // Pop all wakeups that have expired, with their wakers
            self.state.pending_wakeups.lock().unwrap().pop_due(
                current,
                &mut triggered,
                &mut wakers_to_wake,
            );
        }

        // Wake all expired futures outside the lock
        for waker in wakers_to_wake {
            waker.wake();
        }

        triggered
    }

    /// Auto-advance to the next pending wakeup deadline, if any.
    ///
    /// This is useful for benchmarks where we want time to progress automatically
    /// when all tasks are blocked waiting on VirtualSleep futures. Call this
    /// periodically from a monitoring task to prevent deadlocks.
    ///
    /// Returns the deadline that was advanced to, or None if no wakeups pending.
    pub fn try_auto_advance(&self) -> Option<u64> {
        self.try_auto_advance_bounded(Duration::from_secs(1))
    }

    /// Auto-advance with a maximum step size.
    ///
    /// This prevents jumping too far in time, which could trigger idle timeouts
    /// in protocols that check elapsed time since last packet.
    ///
    /// Returns the time advanced to, or None if no pending wakeups or no advancement needed.
    pub fn try_auto_advance_bounded(&self, max_step: Duration) -> Option<u64> {
        // First, trigger any wakeups that have already expired
        self.trigger_expired();

        if let Some(deadline) = self.next_wakeup_deadline() {
            let current = self.now_nanos();
            if deadline > current {
                // Limit the advance to avoid triggering protocol timeouts
                let max_advance = current.saturating_add(max_step.as_nanos() as u64);
                let target = deadline.min(max_advance);
                self.advance_to(target);
                return Some(target);
            }
            // Deadline already passed or equal to current - already handled by trigger_expired
            None
        } else {
            None
        }
    }
}

impl TimeSource for VirtualTime {
    fn now_nanos(&self) -> u64 {
        self.state.current_nanos.load(AtomicOrdering::SeqCst)
    }

    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let deadline = self.now_nanos().saturating_add(duration.as_nanos() as u64);
        self.sleep_until(deadline)
    }

    fn sleep_until(&self, deadline_nanos: u64) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let Some(id) = self.register_future_wakeup(deadline_nanos) else {
            return Box::pin(std::future::ready(()));
        };
        let state = self.state.clone();

        Box::pin(VirtualSleep { id, state })
    }

    fn sleep_cancelable(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let dur_nanos = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        let deadline = self.now_nanos().saturating_add(dur_nanos);
        self.sleep_until_cancelable(deadline)
    }

    fn sleep_until_cancelable(
        &self,
        deadline_nanos: u64,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let Some(id) = self.register_future_wakeup(deadline_nanos) else {
            return Box::pin(std::future::ready(()));
        };
        let state = self.state.clone();
        Box::pin(CancelableVirtualSleep {
            inner: VirtualSleep { id, state },
        })
    }

    fn timeout<F, T>(
        &self,
        duration: Duration,
        future: F,
    ) -> Pin<Box<dyn Future<Output = Option<T>> + Send>>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let deadline = self.now_nanos().saturating_add(duration.as_nanos() as u64);
        let sleep = self.sleep_until(deadline);
        Box::pin(async move {
            tokio::select! {
                biased;
                result = future => Some(result),
                _ = sleep => None,
            }
        })
    }

    /// VirtualTime uses a 24-hour timeout to avoid premature disconnections
    /// when auto-advance advances time faster than packets can be delivered.
    /// With 100x time acceleration (10ms per 100µs), 24 hours of virtual time
    /// takes ~14 minutes of real time.
    fn connection_idle_timeout(&self) -> Duration {
        Duration::from_secs(86400) // 24 hours
    }

    /// Disable keepalive for VirtualTime connections. See [`TimeSource::supports_keepalive`].
    fn supports_keepalive(&self) -> bool {
        false
    }
}

/// Future returned by `VirtualTime::sleep()`.
struct VirtualSleep {
    id: WakeupId,
    state: Arc<VirtualTimeState>,
}

impl Future for VirtualSleep {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // The check and the waker registration are one step under the one
        // lock, so advance_to() cannot run between them and miss the waker.
        // A replaced waker is dropped after the lock is released.
        let registered = self
            .state
            .pending_wakeups
            .lock()
            .unwrap()
            .register_waker(self.id, cx.waker());
        match registered {
            Some(replaced) => {
                drop(replaced);
                Poll::Pending
            }
            None => Poll::Ready(()),
        }
    }
}

// SAFETY: VirtualSleep is Send because:
// 1. `id` is a simple Copy type (WakeupId = u64)
// 2. `state` is Arc<VirtualTimeState> which is Send when VirtualTimeState is Send + Sync
// 3. VirtualTimeState contains:
//    - AtomicU64 (Send + Sync)
//    - Mutex<WakeupQueue>: a heap of Wakeup (only u64s) and a map of
//      WakeupId to Option<Waker>, where Waker is Send + Sync
// All components are Send, so VirtualSleep is safe to send across threads.
unsafe impl Send for VirtualSleep {}

/// Future returned by `VirtualTime::sleep_cancelable()`: a [`VirtualSleep`]
/// that removes its wakeup and waker when dropped.
struct CancelableVirtualSleep {
    inner: VirtualSleep,
}

impl Future for CancelableVirtualSleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.inner).poll(cx)
    }
}

impl Drop for CancelableVirtualSleep {
    fn drop(&mut self) {
        // Already gone if the wakeup fired. The removed waker is dropped
        // after the lock is released.
        let removed = self
            .inner
            .state
            .pending_wakeups
            .lock()
            .unwrap()
            .cancel(self.inner.id);
        drop(removed);
    }
}

// ============================================================================
// TimeSourceInterval - Interval implementation for TimeSource
// ============================================================================

/// An interval timer that works with any `TimeSource`.
///
/// Similar to `tokio::time::Interval`, but uses the `TimeSource` abstraction
/// for deterministic simulation support.
///
/// # Missed Tick Behavior
///
/// Uses "skip" behavior: if time advances past multiple tick deadlines,
/// we skip to the next future deadline rather than catching up.
///
/// # Allocation
///
/// The sleep for the pending deadline is created once and kept across polls
/// (and across cancelled `tick()` futures), so a select loop that polls the
/// interval many times per period allocates one sleep per period, not one per
/// poll (#5795).
pub struct TimeSourceInterval<T: TimeSource> {
    time_source: T,
    period_nanos: u64,
    next_tick_nanos: u64,
    /// Sleep armed for `next_tick_nanos` (the deadline it was created for).
    sleep: Option<(u64, BoxedSleep)>,
}

/// A boxed sleep future as returned by [`TimeSource::sleep_until`].
pub type BoxedSleep = Pin<Box<dyn Future<Output = ()> + Send>>;

impl<T: TimeSource> TimeSourceInterval<T> {
    /// Creates a new interval that ticks every `period`.
    ///
    /// The first tick is immediate (at creation time).
    pub fn new(time_source: T, period: Duration) -> Self {
        let now = time_source.now_nanos();
        let period_nanos = period.as_nanos() as u64;
        Self {
            time_source,
            period_nanos,
            // First tick is immediate - set next_tick to now so tick() returns immediately first time
            next_tick_nanos: now,
            sleep: None,
        }
    }

    /// Creates a new interval that starts ticking at `start` time.
    pub fn new_at(time_source: T, start_nanos: u64, period: Duration) -> Self {
        let period_nanos = period.as_nanos() as u64;
        Self {
            time_source,
            period_nanos,
            next_tick_nanos: start_nanos,
            sleep: None,
        }
    }

    /// Waits for the next tick.
    ///
    /// If the next tick deadline has already passed, returns immediately
    /// and schedules the next tick for the future (skip behavior).
    ///
    /// Cancel-safe: dropping the returned future loses nothing; the armed
    /// sleep and the deadline are kept in `self`.
    pub async fn tick(&mut self) {
        std::future::poll_fn(|cx| self.poll_tick(cx)).await
    }

    /// Poll-based form of [`tick`](Self::tick).
    pub fn poll_tick(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        let now = self.time_source.now_nanos();

        if now >= self.next_tick_nanos {
            // Deadline has passed - skip to next future tick
            // Calculate how many periods have elapsed and skip them
            let elapsed = now - self.next_tick_nanos;
            let periods_elapsed = elapsed / self.period_nanos + 1;
            self.next_tick_nanos += periods_elapsed * self.period_nanos;
            self.sleep = None;
            return std::task::Poll::Ready(());
        }

        // Wait until the deadline, reusing the sleep armed for it.
        let deadline = self.next_tick_nanos;
        if !matches!(&self.sleep, Some((armed, _)) if *armed == deadline) {
            self.sleep = Some((deadline, self.time_source.sleep_until(deadline)));
        }
        let Some((_, sleep)) = self.sleep.as_mut() else {
            unreachable!("armed just above");
        };
        match sleep.as_mut().poll(cx) {
            std::task::Poll::Ready(()) => {
                self.sleep = None;
                self.next_tick_nanos += self.period_nanos;
                std::task::Poll::Ready(())
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }

    /// Returns the period of this interval.
    pub fn period(&self) -> Duration {
        Duration::from_nanos(self.period_nanos)
    }

    /// Resets the interval to start ticking from now.
    pub fn reset(&mut self) {
        self.next_tick_nanos = self.time_source.now_nanos() + self.period_nanos;
        self.sleep = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Tests for the standard VirtualTime implementation (non-MadSim).
    // These use internal APIs like register_wakeup() that only exist in the standard impl.

    fn pending_waker_count(vt: &VirtualTime) -> usize {
        vt.state
            .pending_wakeups
            .lock()
            .unwrap()
            .live
            .values()
            .filter(|waker| waker.is_some())
            .count()
    }

    /// A sleep re-polled with a different waker wakes the LATEST waker when
    /// it fires, not the one it was first polled with: a task that moved (or
    /// a select that re-polled through another context) must not be left
    /// waiting. Keeping the stale waker would pass every other test and show
    /// only as a simulation that hangs.
    #[test]
    fn a_repolled_sleep_wakes_the_latest_waker() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Count(AtomicUsize);
        impl std::task::Wake for Count {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let vt = VirtualTime::new();
        let first = Arc::new(Count(AtomicUsize::new(0)));
        let second = Arc::new(Count(AtomicUsize::new(0)));
        let waker_a = Waker::from(first.clone());
        let waker_b = Waker::from(second.clone());
        for cancelable in [false, true] {
            // Made per round: the first round's advance would fire a sleep
            // made before it.
            let mut sleep = if cancelable {
                vt.sleep_cancelable(Duration::from_secs(1))
            } else {
                vt.sleep(Duration::from_secs(1))
            };
            assert!(
                sleep
                    .as_mut()
                    .poll(&mut Context::from_waker(&waker_a))
                    .is_pending()
            );
            assert!(
                sleep
                    .as_mut()
                    .poll(&mut Context::from_waker(&waker_b))
                    .is_pending()
            );
            vt.advance(Duration::from_secs(1));
            assert!(
                sleep
                    .as_mut()
                    .poll(&mut Context::from_waker(&waker_b))
                    .is_ready()
            );
        }
        assert_eq!(
            second.0.load(Ordering::SeqCst),
            2,
            "B, the latest waker, is woken"
        );
        assert_eq!(
            first.0.load(Ordering::SeqCst),
            0,
            "A, the replaced waker, is not"
        );
    }

    /// Cancelling sleeps does not disturb the ones left: they fire in
    /// deadline order (ties by registration), cancelled ones never fire,
    /// and cancelled entries do not pile up in the heap.
    #[test]
    fn cancelled_sleeps_never_fire_and_do_not_accumulate() {
        let vt = VirtualTime::new();
        let waker = futures::task::noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        let mut kept = Vec::new();
        for i in 0..2_000u64 {
            // Deadlines descend in blocks so heap order differs from
            // registration order.
            let mut sleep = vt.sleep_cancelable(Duration::from_nanos(10_000 - (i % 100) * 10));
            assert!(sleep.as_mut().poll(&mut cx).is_pending());
            if i % 10 == 0 {
                kept.push((10_000 - (i % 100) * 10, i));
            } else {
                drop(sleep);
                continue;
            }
            std::mem::forget(sleep);
        }
        assert_eq!(vt.pending_wakeup_count(), kept.len());
        let heap_len = vt.state.pending_wakeups.lock().unwrap().heap.len();
        assert!(
            heap_len <= 2 * kept.len() + 65,
            "cancelled entries were compacted: {heap_len} for {} pending",
            kept.len()
        );
        kept.sort();
        let fired: Vec<u64> = vt
            .advance(Duration::from_secs(1))
            .iter()
            .map(|id| id.as_u64())
            .collect();
        assert_eq!(
            fired,
            kept.iter().map(|(_, id)| *id).collect::<Vec<_>>(),
            "the kept sleeps fire in deadline order, ties by registration"
        );
        assert_eq!(vt.pending_wakeup_count(), 0);
        assert_eq!(vt.next_wakeup_deadline(), None);
    }

    /// A dropped cancelable sleep leaves no wakeup and no waker; a dropped
    /// plain sleep still leaves its wakeup (simulations rely on that).
    #[test]
    fn dropped_cancelable_sleep_leaves_no_wakeup_and_no_waker() {
        let vt = VirtualTime::new();
        let waker = futures::task::noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        let d = Duration::from_secs(5);

        let mut plain = vt.sleep(d);
        assert!(plain.as_mut().poll(&mut cx).is_pending());
        drop(plain);
        assert_eq!(vt.pending_wakeup_count(), 1, "plain sleep keeps its wakeup");
        assert_eq!(pending_waker_count(&vt), 1, "and its waker");

        let mut cancelable = vt.sleep_cancelable(d);
        assert!(cancelable.as_mut().poll(&mut cx).is_pending());
        assert_eq!(vt.pending_wakeup_count(), 2);
        assert_eq!(pending_waker_count(&vt), 2);
        drop(cancelable);
        assert_eq!(vt.pending_wakeup_count(), 1, "only the plain one remains");
        assert_eq!(pending_waker_count(&vt), 1);

        // Dropped before its first poll: no waker was registered yet.
        drop(vt.sleep_cancelable(d));
        assert_eq!(vt.pending_wakeup_count(), 1);
        assert_eq!(pending_waker_count(&vt), 1);
    }

    /// A cancelable sleep still fires at its deadline, and dropping it after
    /// that is harmless.
    #[test]
    fn cancelable_sleep_fires_at_its_deadline() {
        let vt = VirtualTime::new();
        let waker = futures::task::noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        let mut sleep = vt.sleep_cancelable(Duration::from_millis(10));
        assert!(sleep.as_mut().poll(&mut cx).is_pending());
        vt.advance(Duration::from_millis(10));
        assert!(sleep.as_mut().poll(&mut cx).is_ready());
        drop(sleep);
        assert_eq!(vt.pending_wakeup_count(), 0);
        assert!(
            vt.sleep_cancelable(Duration::ZERO)
                .as_mut()
                .poll(&mut cx)
                .is_ready()
        );
        assert_eq!(
            vt.pending_wakeup_count(),
            0,
            "zero duration registers nothing"
        );
    }

    /// `TimeSourceInterval` keeps ONE armed sleep per period however often it
    /// is polled (#5795), and keeps its skip semantics, under VirtualTime.
    #[test]
    fn interval_registers_one_wakeup_per_period_under_virtual_time() {
        let vt = VirtualTime::new();
        let period = Duration::from_millis(100);
        let mut iv = TimeSourceInterval::new_at(vt.clone(), period.as_nanos() as u64, period);
        let waker = futures::task::noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);

        for _ in 0..20 {
            assert!(iv.poll_tick(&mut cx).is_pending());
        }
        assert_eq!(vt.pending_wakeup_count(), 1, "20 polls, one sleep");

        vt.advance(period);
        assert!(iv.poll_tick(&mut cx).is_ready(), "ticks at the deadline");
        for _ in 0..5 {
            assert!(iv.poll_tick(&mut cx).is_pending());
        }
        assert_eq!(
            vt.pending_wakeup_count(),
            1,
            "one sleep for the next period"
        );

        // Skip behaviour: jumping several periods yields ONE tick, then waits
        // for the next future deadline.
        vt.advance(Duration::from_millis(350));
        assert!(iv.poll_tick(&mut cx).is_ready());
        assert!(
            iv.poll_tick(&mut cx).is_pending(),
            "missed ticks are skipped"
        );
        assert_eq!(vt.now_nanos(), 450_000_000);
    }

    #[test]
    fn test_virtual_time_starts_at_zero() {
        let vt = VirtualTime::new();
        assert_eq!(vt.now_nanos(), 0);
    }

    #[test]
    fn test_virtual_time_advance() {
        let vt = VirtualTime::new();
        vt.advance(Duration::from_secs(10));
        assert_eq!(vt.now_nanos(), 10_000_000_000);
    }

    #[test]
    fn test_virtual_time_wakeup_ordering() {
        let vt = VirtualTime::new();

        // Register wakeups in reverse deadline order
        let _id3 = vt.register_wakeup(300);
        let _id1 = vt.register_wakeup(100);
        let _id2 = vt.register_wakeup(200);

        // Advance to 150, should trigger only id1
        let triggered = vt.advance_to(150);
        assert_eq!(triggered.len(), 1);

        // Advance to 250, should trigger id2
        let triggered = vt.advance_to(250);
        assert_eq!(triggered.len(), 1);

        // Advance to 400, should trigger id3
        let triggered = vt.advance_to(400);
        assert_eq!(triggered.len(), 1);
    }

    #[test]
    fn test_virtual_time_same_deadline_fifo() {
        let vt = VirtualTime::new();

        // Register multiple wakeups at same deadline
        let id1 = vt.register_wakeup(100);
        let id2 = vt.register_wakeup(100);
        let id3 = vt.register_wakeup(100);

        // Should be triggered in registration order
        let triggered = vt.advance_to(100);
        assert_eq!(triggered.len(), 3);
        assert_eq!(triggered[0], id1);
        assert_eq!(triggered[1], id2);
        assert_eq!(triggered[2], id3);
    }

    /// A sleep registered while another thread advances the clock is never
    /// left pending with a deadline the clock has already passed: no later
    /// advance would pop it, so the sleep would never end and
    /// `advance_to_next_wakeup` would stop at it for good (#6220).
    #[test]
    fn a_sleep_registered_during_an_advance_is_never_left_behind() {
        let vt = VirtualTime::new();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for _ in 0..200_000 {
                    vt.advance(Duration::from_nanos(1));
                }
            });
            for _ in 0..3 {
                scope.spawn(|| {
                    for _ in 0..200_000 {
                        drop(vt.sleep_until(vt.now_nanos() + 1));
                    }
                });
            }
        });
        let now = vt.now_nanos();
        let pending = vt.state.pending_wakeups.lock().unwrap();
        let behind = pending.iter().filter(|w| w.deadline <= now).count();
        assert_eq!(behind, 0, "{behind} wakeups at or before {now} ns");
    }

    /// Threads advancing the clock at once never move it backwards: each
    /// reading by one thread is at least the one before.
    #[test]
    fn concurrent_advances_never_move_the_clock_backwards() {
        let vt = VirtualTime::new();
        std::thread::scope(|scope| {
            for start in 0..4u64 {
                let vt = &vt;
                scope.spawn(move || {
                    let mut last = 0;
                    for step in 0..50_000u64 {
                        vt.advance_to(start + 4 * step);
                        let now = vt.now_nanos();
                        assert!(now >= last, "{now} after {last}");
                        last = now;
                    }
                });
            }
        });
        assert_eq!(vt.now_nanos(), 3 + 4 * 49_999);
    }

    #[test]
    fn test_virtual_time_advance_to_next() {
        let vt = VirtualTime::new();

        vt.register_wakeup(50);
        vt.register_wakeup(100);

        // Advance to first wakeup
        let result = vt.advance_to_next_wakeup();
        assert!(result.is_some());
        let (_, deadline) = result.unwrap();
        assert_eq!(deadline, 50);
        assert_eq!(vt.now_nanos(), 50);

        // Advance to second wakeup
        let result = vt.advance_to_next_wakeup();
        assert!(result.is_some());
        let (_, deadline) = result.unwrap();
        assert_eq!(deadline, 100);
        assert_eq!(vt.now_nanos(), 100);

        // No more wakeups
        let result = vt.advance_to_next_wakeup();
        assert!(result.is_none());
    }

    #[test]
    fn test_real_time_basic() {
        let rt = RealTime::new();
        let t1 = rt.now_nanos();
        std::thread::sleep(Duration::from_millis(10));
        let t2 = rt.now_nanos();
        assert!(t2 > t1);
    }

    #[tokio::test]
    async fn test_virtual_time_sleep_immediate() {
        let vt = VirtualTime::with_initial_time(1000);

        // Sleep until past deadline should complete immediately
        let sleep = vt.sleep_until(500);
        tokio::time::timeout(Duration::from_millis(10), sleep)
            .await
            .expect("sleep should complete immediately");
    }

    #[test]
    fn test_virtual_time_wakeup_order_reverse_registration() {
        let vt = VirtualTime::new();

        // Register wakeups in REVERSE order (5, 4, 3, 2, 1)
        for i in (0..5).rev() {
            drop(vt.sleep_until((i + 1) * 100));
        }

        // Wakeups should still fire in deadline order (1, 2, 3, 4, 5)
        let mut fired = Vec::new();
        while let Some((id, deadline)) = vt.advance_to_next_wakeup() {
            fired.push((id.as_u64(), deadline));
        }

        // Verify ordering - each deadline should be >= previous
        for i in 1..fired.len() {
            assert!(
                fired[i].1 >= fired[i - 1].1,
                "Wakeups should be ordered by deadline, not registration order"
            );
        }

        // Verify we got all 5 wakeups
        assert_eq!(fired.len(), 5);
    }

    #[tokio::test(start_paused = true)]
    async fn test_real_time_sleep_until_past_and_overflow_boundaries() {
        let rt = RealTime::new();
        tokio::time::advance(Duration::from_millis(20)).await;
        let now = rt.now_nanos();
        assert!(now >= 20_000_000);

        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);

        // Strictly past deadlines (0 and now/2) and equal deadline (now) must
        // resolve Ready on the very first poll with zero clock advance.
        for deadline in [0, now / 2, now] {
            let mut fut = rt.sleep_until_cancelable(deadline);
            assert!(
                fut.as_mut().poll(&mut cx).is_ready(),
                "deadline {deadline} <= now {now} must be immediately ready"
            );
        }

        // Extreme u64::MAX deadline must not panic on Instant overflow and stays
        // pending until dropped.
        let mut far = rt.sleep_until_cancelable(u64::MAX);
        assert!(far.as_mut().poll(&mut cx).is_pending());
    }
}
