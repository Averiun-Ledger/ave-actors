//! Resource micro-benchmarks for sink fanout, path selection, router
//! broadcasts and sink diagnostics.
//!
//! The binary is deliberately independent from Criterion: it runs a fixed
//! number of warmup and measured iterations, records every sample and prints
//! one machine-readable line per sample. Runs can be alternated between two
//! compiled variants so thermal and scheduling bias is shared.
//!
//! Scenarios:
//!   sink <mode> <sinks> <subs> <events> <name_filter> <sub_filter> <iters>
//!   pattern <paths> <pattern> <mode> <iters>
//!   router <workers> <mode> <iters>
//!   log <drops> [subs] <iters>
//!
//! `mode` is `send`, `all` or `filtered` for sinks; `resolve`, `fresh`,
//! `construct`, `clone` or `hold` for patterns; `success` or `failure` for
//! routers.
//!
//! The counting allocator only exists in this benchmark binary. It is
//! disabled outside the measured interval so setup stays out of the numbers.

use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorPath, ActorRef, ActorSystem, Error, Event,
    Handler, Message, NotPersistentActor, Router, RouterMsg, RoutingStrategy,
    Sink, SinkEntry, Subscriber, SystemRef,
};
use serde::{Deserialize, Serialize};
use std::alloc::{GlobalAlloc, Layout, System};
use std::hint::black_box;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use tracing::info_span;

// ---------------------------------------------------------------------------
// Counting allocator (benchmark binary only)
// ---------------------------------------------------------------------------

struct CountingAllocator;

static TRACKING: AtomicBool = AtomicBool::new(false);
static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);
static ALLOCATED_BYTES: AtomicU64 = AtomicU64::new(0);
static LIVE_BYTES: AtomicI64 = AtomicI64::new(0);
static PEAK_BYTES: AtomicI64 = AtomicI64::new(0);

#[inline]
fn track_alloc(size: usize) {
    if !TRACKING.load(Ordering::Relaxed) {
        return;
    }
    ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
    ALLOCATED_BYTES.fetch_add(size as u64, Ordering::Relaxed);
    let live =
        LIVE_BYTES.fetch_add(size as i64, Ordering::Relaxed) + size as i64;
    PEAK_BYTES.fetch_max(live, Ordering::Relaxed);
}

#[inline]
fn track_free(size: usize) {
    if !TRACKING.load(Ordering::Relaxed) {
        return;
    }
    LIVE_BYTES.fetch_sub(size as i64, Ordering::Relaxed);
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            track_alloc(layout.size());
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            track_alloc(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        track_free(layout.size());
        unsafe { System.dealloc(ptr, layout) };
    }

    unsafe fn realloc(
        &self,
        ptr: *mut u8,
        layout: Layout,
        new_size: usize,
    ) -> *mut u8 {
        let new_ptr = unsafe { System.realloc(ptr, layout, new_size) };
        if !new_ptr.is_null() && TRACKING.load(Ordering::Relaxed) {
            ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
            ALLOCATED_BYTES.fetch_add(new_size as u64, Ordering::Relaxed);
            let live = LIVE_BYTES.fetch_add(
                new_size as i64 - layout.size() as i64,
                Ordering::Relaxed,
            ) + new_size as i64
                - layout.size() as i64;
            PEAK_BYTES.fetch_max(live, Ordering::Relaxed);
        }
        new_ptr
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

#[derive(Clone, Copy, Debug, Default)]
struct AllocSample {
    allocations: u64,
    bytes: u64,
    live_start: i64,
    live_end: i64,
    peak: i64,
}

impl AllocSample {
    fn start() -> Self {
        let live = LIVE_BYTES.load(Ordering::Relaxed);
        Self {
            allocations: 0,
            bytes: 0,
            live_start: live,
            live_end: live,
            peak: live,
        }
    }

    fn stop(self) -> Self {
        TRACKING.store(false, Ordering::Relaxed);
        Self {
            allocations: ALLOCATIONS.load(Ordering::Relaxed),
            bytes: ALLOCATED_BYTES.load(Ordering::Relaxed),
            live_start: self.live_start,
            live_end: LIVE_BYTES.load(Ordering::Relaxed),
            peak: PEAK_BYTES.load(Ordering::Relaxed),
        }
    }

    fn retained(&self) -> i64 {
        self.live_end - self.live_start
    }

    fn peak_extra(&self) -> i64 {
        self.peak - self.live_start
    }
}

fn begin_measurement() -> AllocSample {
    let sample = AllocSample::start();
    ALLOCATIONS.store(0, Ordering::Relaxed);
    ALLOCATED_BYTES.store(0, Ordering::Relaxed);
    PEAK_BYTES.store(sample.live_start, Ordering::Relaxed);
    TRACKING.store(true, Ordering::Relaxed);
    sample
}

fn end_measurement(sample: AllocSample) -> AllocSample {
    sample.stop()
}

// ---------------------------------------------------------------------------
// Tracing event counter (benchmark binary only)
// ---------------------------------------------------------------------------

static TRACED_EVENTS: AtomicU64 = AtomicU64::new(0);

struct EventCounter;

impl tracing::Subscriber for EventCounter {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.level() <= &tracing::Level::WARN
    }

    fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
        Some(tracing::level_filters::LevelFilter::WARN)
    }

    fn new_span(
        &self,
        _span: &tracing::span::Attributes<'_>,
    ) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(
        &self,
        _span: &tracing::span::Id,
        _values: &tracing::span::Record<'_>,
    ) {
    }

    fn record_follows_from(
        &self,
        _span: &tracing::span::Id,
        _follows: &tracing::span::Id,
    ) {
    }

    fn event(&self, _event: &tracing::Event<'_>) {
        TRACED_EVENTS.fetch_add(1, Ordering::Relaxed);
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

/// Counting writer for the formatting subscriber: one newline is one line.
#[derive(Clone, Copy)]
struct CountingSink;

impl Write for CountingSink {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let lines = bytes.iter().filter(|byte| **byte == b'\n').count();
        if lines > 0 {
            TRACED_EVENTS.fetch_add(lines as u64, Ordering::Relaxed);
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CountingSink {
    type Writer = Self;

    fn make_writer(&'a self) -> Self::Writer {
        *self
    }
}

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

fn parse_usize(args: &[String], index: usize, name: &str) -> usize {
    args.get(index)
        .unwrap_or_else(|| panic!("missing argument {name}"))
        .parse()
        .unwrap_or_else(|_| panic!("invalid argument {name}"))
}

fn parse_filter(args: &[String], index: usize, name: &str) -> Filter {
    match args.get(index).map(String::as_str) {
        Some("all") => Filter::All,
        Some("none") => Filter::None,
        Some("subset") => Filter::Subset,
        other => panic!("invalid {name}: {other:?}"),
    }
}

#[derive(Clone, Copy, Debug)]
enum Filter {
    All,
    None,
    Subset,
}

impl Filter {
    fn accepts_name(self, name: &str) -> bool {
        match self {
            Self::All => true,
            Self::None => false,
            Self::Subset => match name.as_bytes().last() {
                Some(byte) => byte.is_multiple_of(2),
                None => false,
            },
        }
    }

    fn accepts_index(self, index: usize) -> bool {
        match self {
            Self::All => true,
            Self::None => false,
            Self::Subset => index.is_multiple_of(2),
        }
    }
}

fn accepted_subscribers(subs: usize, filter: Filter) -> usize {
    (0..subs)
        .filter(|index| filter.accepts_index(*index))
        .count()
}

fn accepted_sinks(sinks: usize, filter: Filter) -> usize {
    (0..sinks)
        .filter(|index| filter.accepts_name(&format!("sink-{index}")))
        .count()
}

fn system() -> (
    SystemRef,
    tokio::task::JoinHandle<ave_actors_actor::ShutdownReason>,
    tokio::runtime::Runtime,
) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .expect("bench runtime");
    let (system, mut runner) = rt.block_on(async {
        ActorSystem::create(CancellationToken::new(), CancellationToken::new())
    });
    let handle = rt.spawn(async move { runner.run().await });
    (system, handle, rt)
}

fn percentile(sorted: &[f64], fraction: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let index = ((sorted.len() as f64 - 1.0) * fraction).round() as usize;
    sorted[index]
}

fn report_samples(
    scenario: &str,
    params: &str,
    samples: &[(f64, u64, u64, i64, i64, u64)],
) {
    let mut nanos: Vec<f64> = samples.iter().map(|s| s.0).collect();
    let mut allocs: Vec<f64> = samples.iter().map(|s| s.1 as f64).collect();
    nanos.sort_by(f64::total_cmp);
    allocs.sort_by(f64::total_cmp);
    let median = percentile(&nanos, 0.5);
    let p95 = percentile(&nanos, 0.95);
    let alloc_median = percentile(&allocs, 0.5);
    let alloc_p95 = percentile(&allocs, 0.95);
    println!(
        "RESULT scenario={scenario} {params} n={} median_ns={median:.1} \
         p95_ns={p95:.1} median_alloc={alloc_median:.1} \
         p95_alloc={alloc_p95:.1}",
        samples.len()
    );
}

// ---------------------------------------------------------------------------
// Sink fan-out
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BenchEvent {
    id: u32,
}

impl Event for BenchEvent {}

#[derive(Debug, Clone, Copy)]
enum SinkMode {
    Send,
    All,
    Filtered,
}

#[derive(Debug, Clone)]
enum EmitMsg {
    Emit {
        id: u32,
        mode: SinkMode,
        filter: Filter,
    },
    Flush,
}

impl Message for EmitMsg {}

#[derive(Clone)]
struct EmitterActor;

impl NotPersistentActor for EmitterActor {}

#[async_trait]
impl Actor for EmitterActor {
    type Message = EmitMsg;
    type Response = ();
    type Event = BenchEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("BenchEmitter", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for EmitterActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: EmitMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        match msg {
            EmitMsg::Emit { id, mode, filter } => {
                if matches!(mode, SinkMode::All) {
                    ctx.publish_all(BenchEvent { id });
                } else {
                    ctx.publish_filtered(
                        |name| filter.accepts_name(name),
                        BenchEvent { id },
                    );
                }
                Ok(())
            }
            EmitMsg::Flush => Ok(()),
        }
    }
}

#[derive(Clone)]
struct CountingSub {
    count: Arc<AtomicU64>,
}

#[async_trait]
impl Subscriber<BenchEvent> for CountingSub {
    async fn notify(&self, _event: Arc<BenchEvent>) -> Result<(), Error> {
        self.count.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

fn run_sink(args: &[String]) {
    let mode = match args.first().map(String::as_str) {
        Some("send") => SinkMode::Send,
        Some("all") => SinkMode::All,
        Some("filtered") => SinkMode::Filtered,
        other => panic!("invalid sink mode: {other:?}"),
    };
    let sinks = parse_usize(args, 1, "sinks");
    let subs = parse_usize(args, 2, "subs");
    let events = parse_usize(args, 3, "events");
    let name_filter = parse_filter(args, 4, "name_filter");
    let sub_filter = parse_filter(args, 5, "sub_filter");
    let iters = parse_usize(args, 6, "iters");
    let warmup = 5;

    let (system, _runner, rt) = system();
    let actor = rt
        .block_on(system.create_root_actor("emitter", EmitterActor))
        .expect("create emitter");
    let capacity = events + 8;
    let mut sink_handles: Vec<Sink<BenchEvent>> = Vec::with_capacity(sinks);
    let delivered = Arc::new(AtomicU64::new(0));
    let barrier = Arc::new(AtomicU64::new(0));
    for s in 0..sinks {
        let sink = rt
            .block_on(async {
                actor.register_sink_with_buffer(
                    format!("sink-{s}"),
                    None,
                    capacity,
                )
            })
            .expect("register sink");
        for i in 0..subs {
            let filter = sub_filter;
            let interested = filter.accepts_index(i);
            let subscriber = CountingSub {
                count: Arc::clone(&delivered),
            };
            let entry = SinkEntry::new(format!("sub-{i}"), subscriber)
                .filter(move |_event: &BenchEvent| interested);
            rt.block_on(async { sink.add_entry(entry) })
                .expect("add subscriber");
        }
        let sentinel = CountingSub {
            count: Arc::clone(&barrier),
        };
        rt.block_on(async { sink.add("__sentinel", sentinel) })
            .expect("add sentinel");
        sink_handles.push(sink);
    }

    let accepted_sub = accepted_subscribers(subs, sub_filter);
    let accepted_sink = match mode {
        SinkMode::Send => 1,
        SinkMode::All => sinks,
        SinkMode::Filtered => accepted_sinks(sinks, name_filter),
    };
    let per_event = accepted_sub * accepted_sink;
    let measured_deliveries = per_event * events;
    let barrier_deliveries = accepted_sink * events;
    let expected_total = measured_deliveries + barrier_deliveries;

    let mut samples = Vec::with_capacity(iters);
    for iteration in 0..(warmup + iters) {
        let before_delivered = delivered.load(Ordering::Relaxed);
        let before_barrier = barrier.load(Ordering::Relaxed);
        let measured = iteration >= warmup;
        let alloc = if measured {
            Some(begin_measurement())
        } else {
            None
        };
        let start = Instant::now();
        match mode {
            SinkMode::Send => {
                let sink = &sink_handles[0];
                for id in 0..events {
                    sink.send(Arc::new(BenchEvent { id: id as u32 }));
                }
            }
            SinkMode::All | SinkMode::Filtered => {
                rt.block_on(async {
                    for id in 0..events {
                        actor
                            .tell(EmitMsg::Emit {
                                id: id as u32,
                                mode,
                                filter: name_filter,
                            })
                            .await
                            .expect("tell emitter");
                    }
                    actor.ask(EmitMsg::Flush).await.expect("flush emitter");
                });
            }
        }
        // Barrier: the sentinel is registered last, so its delivery proves
        // the dispatcher forwarded every accepted event to every target.
        let wait = async {
            loop {
                let got = delivered.load(Ordering::Relaxed) - before_delivered
                    + barrier.load(Ordering::Relaxed)
                    - before_barrier;
                if got >= expected_total as u64 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        };
        rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(30), wait)
                .await
                .expect("sink barrier timed out");
        });
        let elapsed = start.elapsed();
        if let Some(alloc) = alloc {
            let alloc = end_measurement(alloc);
            let got_delivered =
                delivered.load(Ordering::Relaxed) - before_delivered;
            let got_barrier = barrier.load(Ordering::Relaxed) - before_barrier;
            assert_eq!(
                got_delivered, measured_deliveries as u64,
                "measured delivery count"
            );
            assert_eq!(
                got_barrier, barrier_deliveries as u64,
                "barrier delivery count"
            );
            samples.push((
                elapsed.as_nanos() as f64,
                alloc.allocations,
                alloc.bytes,
                alloc.retained(),
                alloc.peak_extra(),
                got_delivered,
            ));
        }
    }

    let params = format!(
        "mode={} sinks={sinks} subs={subs} events={events} \
         name_filter={name_filter:?} sub_filter={sub_filter:?} \
         accepted_sinks={accepted_sink} accepted_subs={accepted_sub}",
        match mode {
            SinkMode::Send => "send",
            SinkMode::All => "all",
            SinkMode::Filtered => "filtered",
        }
    );
    report_samples("sink", &params, &samples);
    for (index, (ns, alloc, bytes, retained, peak, deliveries)) in
        samples.iter().enumerate()
    {
        println!(
            "SAMPLE scenario=sink iter={index} ns={ns:.0} alloc={alloc} \
             bytes={bytes} retained={retained} peak={peak} \
             deliveries={deliveries}"
        );
    }
    system.stop_system();
}

// ---------------------------------------------------------------------------
// Pattern resolution
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct NullActor;

impl NotPersistentActor for NullActor {}

#[async_trait]
impl Actor for NullActor {
    type Message = ();
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("NullActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for NullActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: (),
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }
}

fn run_pattern(args: &[String]) {
    let paths = parse_usize(args, 0, "paths");
    let pattern = args.get(1).unwrap_or_else(|| panic!("missing pattern"));
    let mode = args
        .get(2)
        .map(String::as_str)
        .unwrap_or_else(|| panic!("missing pattern mode"));
    let iters = parse_usize(args, 3, "iters");
    let warmup = 20;

    let (system, _runner, rt) = system();
    let mut refs = Vec::with_capacity(paths);
    rt.block_on(async {
        for index in 0..paths {
            let actor = system
                .create_root_actor(&format!("worker-{index}"), NullActor)
                .await
                .expect("create worker");
            refs.push(actor);
        }
    });
    let selection = system.select_pattern(pattern);
    let mut samples = Vec::with_capacity(iters);
    for iteration in 0..(warmup + iters) {
        let measured = iteration >= warmup;
        let alloc = if measured {
            Some(begin_measurement())
        } else {
            None
        };
        let start = Instant::now();
        let mut held = Vec::new();
        match mode {
            "resolve" => {
                let found = rt.block_on(selection.resolve::<NullActor>());
                black_box(found.len());
            }
            "fresh" => {
                let selection = system.select_pattern(pattern);
                let found = rt.block_on(selection.resolve::<NullActor>());
                black_box(found.len());
            }
            "construct" => {
                let selection = system.select_pattern(pattern);
                black_box(&selection);
            }
            "clone" => {
                let cloned = selection.clone();
                black_box(&cloned);
            }
            "hold" => {
                held.reserve(paths);
                for _ in 0..paths {
                    held.push(system.select_pattern(pattern));
                }
                black_box(held.len());
            }
            other => panic!("invalid pattern mode: {other}"),
        }
        let elapsed = start.elapsed();
        if let Some(alloc) = alloc {
            let alloc = end_measurement(alloc);
            samples.push((
                elapsed.as_nanos() as f64,
                alloc.allocations,
                alloc.bytes,
                alloc.retained(),
                alloc.peak_extra(),
                0,
            ));
        }
        drop(held);
    }
    let params = format!("paths={paths} pattern={pattern:?} mode={mode}");
    report_samples("pattern", &params, &samples);
    for (index, (ns, alloc, bytes, retained, peak, _)) in
        samples.iter().enumerate()
    {
        println!(
            "SAMPLE scenario=pattern iter={index} ns={ns:.0} alloc={alloc} \
             bytes={bytes} retained={retained} peak={peak}"
        );
    }
    system.stop_system();
}

// ---------------------------------------------------------------------------
// Router broadcast
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq)]
struct EchoMsg(u64);

impl Message for EchoMsg {}

#[derive(Debug, Clone, Copy, PartialEq)]
struct EchoResponse(u64);

impl ave_actors_actor::Response for EchoResponse {}

#[derive(Clone, Copy, Debug)]
struct EchoWorker;

impl NotPersistentActor for EchoWorker {}

#[async_trait]
impl Actor for EchoWorker {
    type Message = EchoMsg;
    type Response = EchoResponse;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("EchoWorker", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for EchoWorker {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: EchoMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<EchoResponse, Error> {
        Ok(EchoResponse(msg.0))
    }
}

#[derive(Clone, Copy, Debug)]
struct RejectWorker;

impl NotPersistentActor for RejectWorker {}

#[async_trait]
impl Actor for RejectWorker {
    type Message = EchoMsg;
    type Response = EchoResponse;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("RejectWorker", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for RejectWorker {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: EchoMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<EchoResponse, Error> {
        Err(Error::Functional {
            description: "intentional broadcast rejection".to_owned(),
        })
    }
}

fn measure_router<W>(
    rt: &tokio::runtime::Runtime,
    system: &SystemRef,
    refs: Vec<ActorRef<W>>,
    expect_success: bool,
    warmup: usize,
    iters: usize,
) -> Vec<(f64, u64, u64, i64, i64, u64)>
where
    W: Actor<Message = EchoMsg, Response = EchoResponse>
        + Handler<W>
        + NotPersistentActor
        + std::fmt::Debug,
{
    let router = rt
        .block_on(system.create_root_actor(
            "router",
            Router::new(refs, RoutingStrategy::Broadcast),
        ))
        .expect("create router");

    let mut samples = Vec::with_capacity(iters);
    for iteration in 0..(warmup + iters) {
        let measured = iteration >= warmup;
        let alloc = if measured {
            Some(begin_measurement())
        } else {
            None
        };
        let start = Instant::now();
        let outcome = rt.block_on(router.ask(RouterMsg::Route(EchoMsg(41))));
        if expect_success {
            match outcome.expect("broadcast success") {
                ave_actors_actor::RouterResponse::Routed(EchoResponse(
                    value,
                )) => assert_eq!(value, 41),
                other => panic!("unexpected router response: {other:?}"),
            }
        } else {
            assert!(matches!(outcome, Err(Error::PartialDelivery { .. })));
        }
        let elapsed = start.elapsed();
        if let Some(alloc) = alloc {
            let alloc = end_measurement(alloc);
            samples.push((
                elapsed.as_nanos() as f64,
                alloc.allocations,
                alloc.bytes,
                alloc.retained(),
                alloc.peak_extra(),
                0,
            ));
        }
    }
    samples
}

fn run_router(args: &[String]) {
    let workers = parse_usize(args, 0, "workers");
    let mode = args
        .get(1)
        .map(String::as_str)
        .unwrap_or_else(|| panic!("missing router mode"));
    let iters = parse_usize(args, 2, "iters");
    let warmup = 5;

    let (system, _runner, rt) = system();
    let samples = match mode {
        "success" => {
            let refs = rt.block_on(async {
                let mut refs = Vec::with_capacity(workers);
                for index in 0..workers {
                    let worker = system
                        .create_root_actor(
                            &format!("worker-{index}"),
                            EchoWorker,
                        )
                        .await
                        .expect("create worker");
                    refs.push(worker);
                }
                refs
            });
            measure_router(&rt, &system, refs, true, warmup, iters)
        }
        "failure" => {
            let refs = rt.block_on(async {
                let mut refs = Vec::with_capacity(workers);
                for index in 0..workers {
                    let worker = system
                        .create_root_actor(
                            &format!("worker-{index}"),
                            RejectWorker,
                        )
                        .await
                        .expect("create worker");
                    refs.push(worker);
                }
                refs
            });
            measure_router(&rt, &system, refs, false, warmup, iters)
        }
        other => panic!("invalid router mode: {other}"),
    };

    let params = format!("workers={workers} mode={mode}");
    report_samples("router", &params, &samples);
    for (index, (ns, alloc, bytes, retained, peak, _)) in
        samples.iter().enumerate()
    {
        println!(
            "SAMPLE scenario=router iter={index} ns={ns:.0} alloc={alloc} \
             bytes={bytes} retained={retained} peak={peak}"
        );
    }
    system.stop_system();
}

// ---------------------------------------------------------------------------
// Sink drop logging
// ---------------------------------------------------------------------------

struct BlockingSubscriber {
    delivered: Arc<AtomicU64>,
    release: tokio::sync::watch::Receiver<bool>,
}

#[async_trait]
impl Subscriber<BenchEvent> for BlockingSubscriber {
    async fn notify(&self, _event: Arc<BenchEvent>) -> Result<(), Error> {
        self.delivered.fetch_add(1, Ordering::Relaxed);
        let mut release = self.release.clone();
        let _ = release.wait_for(|open| *open).await;
        Ok(())
    }
}

struct FailingSubscriber {
    delivered: Arc<AtomicU64>,
}

#[async_trait]
impl Subscriber<BenchEvent> for FailingSubscriber {
    async fn notify(&self, _event: Arc<BenchEvent>) -> Result<(), Error> {
        self.delivered.fetch_add(1, Ordering::Relaxed);
        Err(Error::Functional {
            description: "benchmark subscriber failure".to_owned(),
        })
    }
}

fn run_log(args: &[String]) {
    let drops = parse_usize(args, 0, "drops");
    let (subs, iters) = if args.len() >= 3 {
        (parse_usize(args, 1, "subs"), parse_usize(args, 2, "iters"))
    } else {
        (1, parse_usize(args, 1, "iters"))
    };
    let mode = std::env::var("OPT_LOG_MODE").unwrap_or_else(|_| "fail".into());
    let drop_mode = mode == "drop";
    let warmup = 3;

    let (system, _runner, rt) = system();
    let actor = rt
        .block_on(system.create_root_actor("emitter", EmitterActor))
        .expect("create emitter");
    let mut samples = Vec::with_capacity(iters);
    let mut deliveries = Vec::with_capacity(iters);
    let mut cleans = Vec::with_capacity(iters);
    for iteration in 0..(warmup + iters) {
        let capacity = if drop_mode { 1 } else { drops + 8 };
        let sink = rt
            .block_on(async {
                actor.register_sink_with_buffer("drops", None, capacity)
            })
            .expect("register sink");
        let delivered = Arc::new(AtomicU64::new(0));
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        rt.block_on(async {
            for index in 0..subs {
                if drop_mode {
                    sink.add(
                        format!("sub-{index}"),
                        BlockingSubscriber {
                            delivered: Arc::clone(&delivered),
                            release: release_rx.clone(),
                        },
                    )
                    .expect("add subscriber");
                } else {
                    sink.add(
                        format!("sub-{index}"),
                        FailingSubscriber {
                            delivered: Arc::clone(&delivered),
                        },
                    )
                    .expect("add subscriber");
                }
            }
        });

        let measured = iteration >= warmup;
        let before_events = TRACED_EVENTS.load(Ordering::Relaxed);
        let alloc = if measured {
            Some(begin_measurement())
        } else {
            None
        };
        let start = Instant::now();
        for _ in 0..drops {
            sink.send(Arc::new(BenchEvent { id: 0 }));
        }
        if drop_mode {
            release_tx.send(true).expect("subscribers stay alive");
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let clean = rt.block_on(sink.shutdown(deadline));
        let elapsed = start.elapsed();
        let after_events = TRACED_EVENTS.load(Ordering::Relaxed);
        if let Some(alloc) = alloc {
            let alloc = end_measurement(alloc);
            samples.push((
                elapsed.as_nanos() as f64,
                alloc.allocations,
                alloc.bytes,
                alloc.retained(),
                alloc.peak_extra(),
                after_events - before_events,
            ));
            deliveries.push(delivered.load(Ordering::Relaxed));
            cleans.push(u8::from(clean));
        }
    }
    let params = format!("events={drops} subs={subs} mode={mode}");
    report_samples("log", &params, &samples);
    for (index, (ns, alloc, bytes, retained, peak, events)) in
        samples.iter().enumerate()
    {
        println!(
            "SAMPLE scenario=log iter={index} ns={ns:.0} alloc={alloc} \
             bytes={bytes} retained={retained} peak={peak} \
             log_events={events} delivered={} clean={}",
            deliveries[index], cleans[index]
        );
    }
    system.stop_system();
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

fn main() {
    // Select the tracing configuration: a counter (default), no subscriber,
    // or a formatting subscriber that models production logging cost.
    match std::env::var("OPT_TRACING").as_deref() {
        Ok("none") => {}
        Ok("fmt") => {
            let subscriber = tracing_subscriber::fmt()
                .with_writer(CountingSink)
                .with_ansi(false)
                .without_time()
                .finish();
            let _ = tracing::subscriber::set_global_default(subscriber);
        }
        _ => {
            let _ = tracing::subscriber::set_global_default(EventCounter);
        }
    }
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    if matches!(args.first().map(String::as_str), Some("--bench" | "--test")) {
        args.remove(0);
    }
    let Some(scenario) = args.first().map(String::as_str) else {
        print_usage();
        return;
    };
    if matches!(scenario, "-h" | "--help") {
        print_usage();
        return;
    }
    let rest = &args[1..];
    match scenario {
        "sink" => run_sink(rest),
        "pattern" => run_pattern(rest),
        "router" => run_router(rest),
        "log" => run_log(rest),
        other => panic!("unknown scenario: {other}"),
    }
}

fn print_usage() {
    println!(
        "Resource micro-benchmarks; pass one scenario after `--`:\n\
         sink <mode> <sinks> <subs> <events> <name_filter> <sub_filter> \
         <iters>\n\
         pattern <paths> <pattern> <mode> <iters>\n\
         router <workers> <mode> <iters>\n\
         log <drops> [subs] <iters>\n\
         OPT_TRACING=counter|none|fmt; OPT_LOG_MODE=fail|drop"
    );
}
