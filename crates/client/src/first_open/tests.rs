use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use alloy::primitives::{Address, U256};
use decdn_incentive::LaneKey;
use decdn_protocol::client::{StreamError, VoucherRejectReason};

use super::first_open;
use crate::recovery::RecoveryGate;
use crate::source::{FakeFunder, Recovery, ScriptedSource, ctx_with};
use crate::source_set::{SourceSet, StaticSources};
use crate::stop::{ProgressClock, StopPolicy};
use crate::streamer::StreamCandidate;
use crate::{
    Cumulative, GaveUp, HealExhausted, LaneHandle, LaneLease, LaneLedgers, NoSourceHasBlob,
    PoolLedger, UpstreamRefused, UpstreamVoucherRejected,
};

const A: Address = Address::repeat_byte(0xA1);
const B: Address = Address::repeat_byte(0xB2);

fn lane(provider: u8) -> StreamCandidate<ScriptedSource> {
    StreamCandidate {
        source: ScriptedSource::new(vec![7u8; 1024]).unwrap(),
        ctx: Arc::new(Mutex::new(ctx_with(provider, U256::from(1_000u32)))),
        ledger: Arc::new(PoolLedger::new(Cumulative::default())),
        coverage: None,
        lease: LaneLease::new(()),
        widen: None,
    }
}

/// [`first_open`] with a funder that has no way to add funds.
async fn open_first<P, T, O, Fut>(
    sources: &mut SourceSet<'_, P>,
    stop: &StopPolicy,
    open: O,
) -> anyhow::Result<(Address, T)>
where
    P: crate::SourceProvider,
    O: Fn(Arc<StreamCandidate<P::Source>>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<T>>,
{
    let funder = FakeFunder::new(Recovery::Unavailable);
    first_open(
        sources,
        stop,
        &funder,
        &RecoveryGate::new(),
        None,
        None,
        open,
    )
    .await
}

fn provider_of(lane: &StreamCandidate<ScriptedSource>) -> Address {
    lane.ctx.lock().unwrap().provider
}

fn not_found() -> anyhow::Error {
    anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::NotFound))
}

fn policy(limit: Option<Duration>) -> StopPolicy {
    StopPolicy::new(false, limit, Arc::new(ProgressClock::new()))
}

/// Static lanes behind a scripted discovery: each discovery returns the
/// next scripted answer, or never returns once the script runs out.
struct ScriptedDiscovery {
    lanes: StaticSources<ScriptedSource>,
    answers: Mutex<std::collections::VecDeque<Vec<crate::Holder>>>,
    discoveries: AtomicU32,
}

impl crate::SourceProvider for ScriptedDiscovery {
    type Source = ScriptedSource;

    fn discover(&self, hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        let _ = hash;
        self.discoveries.fetch_add(1, Ordering::SeqCst);
        let next = self.answers.lock().unwrap().pop_front();
        Box::pin(async move {
            match next {
                Some(found) => Ok(found),
                None => std::future::pending().await,
            }
        })
    }

    fn connect<'a>(
        &'a self,
        holder: &'a crate::Holder,
        ended: &'a tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        self.lanes.connect(holder, ended)
    }
}

/// Static lanes whose holders answer late: each of `late` joins after its own
/// delay. Discovery finds nothing.
struct LateAnswers {
    lanes: StaticSources<ScriptedSource>,
    late: Mutex<Option<Vec<(Duration, crate::Holder)>>>,
    discoveries: AtomicU32,
}

impl LateAnswers {
    fn new(lanes: StaticSources<ScriptedSource>, late: Vec<(Duration, crate::Holder)>) -> Self {
        Self {
            lanes,
            late: Mutex::new(Some(late)),
            discoveries: AtomicU32::new(0),
        }
    }
}

impl crate::SourceProvider for LateAnswers {
    type Source = ScriptedSource;

    fn discover(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        self.discoveries.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(Vec::new()) })
    }

    fn arrivals(&self) -> Option<crate::SourceStream<'_, crate::Holder>> {
        use futures_util::StreamExt as _;
        let late = self.late.lock().unwrap().take()?;
        Some(Box::pin(futures_util::stream::iter(late).then(
            |(after, holder)| async move {
                tokio::time::sleep(after).await;
                holder
            },
        )))
    }

    fn connect<'a>(
        &'a self,
        holder: &'a crate::Holder,
        ended: &'a tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        self.lanes.connect(holder, ended)
    }
}

/// The first holder of `holders`, and the rest.
fn first_and_rest(holders: Vec<crate::Holder>) -> (crate::Holder, Vec<crate::Holder>) {
    let mut holders = holders.into_iter();
    (holders.next().unwrap(), holders.collect())
}

/// The only known holder declines the open while another node's answer is
/// still on its way: the open waits for it, asks for no discovery meanwhile,
/// and the late holder answers.
#[tokio::test(start_paused = true)]
async fn a_late_holder_answers_after_the_only_holder_declines() -> anyhow::Result<()> {
    let lanes = StaticSources::new(vec![lane(0xA1), lane(0xB2)])?;
    let (sole, late) = first_and_rest(lanes.holders());
    let late = late
        .into_iter()
        .map(|holder| (Duration::from_secs(2), holder))
        .collect();
    let provider = LateAnswers::new(lanes, late);
    let mut set = SourceSet::new(&provider, [0; 32], Arc::default(), vec![sole]);
    let (answered, ()) = open_first(&mut set, &policy(None), |lane| async move {
        if provider_of(&lane) == A {
            return Err(rejected(VoucherRejectReason::BadSignature));
        }
        Ok(())
    })
    .await?;
    assert_eq!(answered, B);
    assert_eq!(provider.discoveries.load(Ordering::SeqCst), 0);
    Ok(())
}

/// Every known holder declined the open and the pending answers bring no
/// other: the open ends once they have all come in, and not before.
#[tokio::test(start_paused = true)]
async fn a_declined_open_ends_once_the_answers_are_in() -> anyhow::Result<()> {
    let lanes = StaticSources::new(vec![lane(0xA1)])?;
    let (sole, _) = first_and_rest(lanes.holders());
    let provider = LateAnswers::new(lanes, vec![(Duration::from_secs(3), sole.clone())]);
    let mut set = SourceSet::new(&provider, [0; 32], Arc::default(), vec![sole]);
    let started = tokio::time::Instant::now();
    let err = open_first(&mut set, &policy(None), |_lane| async {
        Err::<(), _>(rejected(VoucherRejectReason::BadSignature))
    })
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("no node serves"))?;
    assert!(
        err.downcast_ref::<crate::NoNodeWillServe>().is_some(),
        "{err:#}"
    );
    assert_eq!(started.elapsed(), Duration::from_secs(3));
    Ok(())
}

/// The nearer of two sources is a standby: the holder is asked first, and the
/// standby answers once the holder declines.
#[tokio::test(start_paused = true)]
async fn a_standby_answers_after_the_only_holder_declines() -> anyhow::Result<()> {
    let sources = StaticSources::new(vec![lane(0xA1), lane(0xB2)])?;
    let holders = sources
        .holders()
        .into_iter()
        .map(|holder| crate::Holder {
            rank: if holder.provider == A { 9.0 } else { 1.0 },
            role: if holder.provider == B {
                crate::SourceRole::Standby
            } else {
                crate::SourceRole::Node
            },
            ..holder
        })
        .collect();
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), holders);
    let asked = Mutex::new(Vec::new());
    let (answered, ()) = open_first(&mut set, &policy(None), |lane| {
        let provider = provider_of(&lane);
        asked.lock().unwrap().push(provider);
        async move {
            if provider == A {
                return Err(rejected(VoucherRejectReason::BadSignature));
            }
            Ok(())
        }
    })
    .await?;
    assert_eq!(answered, B);
    assert_eq!(*asked.lock().unwrap(), vec![A, B]);
    Ok(())
}

/// A fetch that starts with no holder at all discovers until one appears.
#[tokio::test(start_paused = true)]
async fn an_empty_set_discovers_until_a_holder_appears() -> anyhow::Result<()> {
    let lanes = StaticSources::new(vec![lane(0xA1)])?;
    let found = lanes.holders();
    let provider = ScriptedDiscovery {
        lanes,
        answers: Mutex::new(vec![Vec::new(), found].into()),
        discoveries: AtomicU32::new(0),
    };
    let mut set = SourceSet::new(&provider, [0; 32], Arc::default(), Vec::new());
    let (answered, ()) = open_first(
        &mut set,
        &policy(Some(Duration::from_mins(10))),
        |_| async { Ok(()) },
    )
    .await?;
    assert_eq!(answered, A);
    assert_eq!(provider.discoveries.load(Ordering::SeqCst), 2);
    Ok(())
}

/// Static lanes to nodes that discovery finds and origins an origin round
/// finds, with the order the rounds ran in.
struct NodesThenOrigins {
    lanes: StaticSources<ScriptedSource>,
    nodes: Vec<crate::Holder>,
    origins: Vec<crate::Holder>,
    /// Holders whose answers arrive late, each two seconds after the last.
    late: Mutex<Vec<crate::Holder>>,
    rounds: Mutex<Vec<&'static str>>,
}

impl crate::SourceProvider for NodesThenOrigins {
    type Source = ScriptedSource;

    fn discover(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        self.rounds.lock().unwrap().push("nodes");
        let found = self.nodes.clone();
        Box::pin(async move { Ok(found) })
    }

    fn has_origins(&self) -> bool {
        true
    }

    fn discover_origins(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        self.rounds.lock().unwrap().push("origins");
        let found = self.origins.clone();
        Box::pin(async move { Ok(found) })
    }

    fn origins_note(&self) -> Option<crate::OriginsNote> {
        Some(crate::OriginsNote::Round(
            "the origins were asked too".to_owned(),
        ))
    }

    fn arrivals(&self) -> Option<crate::SourceStream<'_, crate::Holder>> {
        use futures_util::StreamExt as _;
        let late = std::mem::take(&mut *self.late.lock().unwrap());
        (!late.is_empty()).then(|| -> crate::SourceStream<'_, crate::Holder> {
            Box::pin(futures_util::stream::iter(late).then(|holder| async move {
                tokio::time::sleep(Duration::from_secs(2)).await;
                holder
            }))
        })
    }

    fn connect<'a>(
        &'a self,
        holder: &'a crate::Holder,
        ended: &'a tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        self.lanes.connect(holder, ended)
    }
}

/// Node `A` and origin `B`.
fn node_and_origin() -> anyhow::Result<NodesThenOrigins> {
    let lanes = StaticSources::new(vec![lane(0xA1), lane(0xB2)])?;
    let (origins, nodes): (Vec<_>, Vec<_>) =
        lanes.holders().into_iter().partition(|h| h.provider == B);
    Ok(NodesThenOrigins {
        lanes,
        nodes,
        origins: origins
            .into_iter()
            .map(|h| crate::Holder {
                role: crate::SourceRole::Origin,
                ..h
            })
            .collect(),
        late: Mutex::default(),
        rounds: Mutex::new(Vec::new()),
    })
}

/// The only node declines while another node's answer is on its way: the open
/// waits for that answer, and the origins are not asked before it.
#[tokio::test(start_paused = true)]
async fn the_origins_wait_for_every_pending_answer() -> anyhow::Result<()> {
    let mut provider = node_and_origin()?;
    let nodes = std::mem::take(&mut provider.nodes);
    // `B` is the late node here: the origin round would find it too.
    let late = provider.origins.iter().cloned().map(|h| crate::Holder {
        role: crate::SourceRole::Node,
        ..h
    });
    provider.late = Mutex::new(late.collect());
    let mut set = SourceSet::new(&provider, [0; 32], Arc::default(), nodes);
    let (answered, ()) = open_first(&mut set, &policy(None), |lane| async move {
        if provider_of(&lane) == A {
            return Err(rejected(VoucherRejectReason::BadSignature));
        }
        Ok(())
    })
    .await?;
    assert_eq!(answered, B);
    assert!(provider.rounds.lock().unwrap().is_empty());
    Ok(())
}

/// The start order is the holder, the standby, then the origin, whatever
/// their distance.
#[tokio::test(start_paused = true)]
async fn a_standby_is_asked_before_an_origin() -> anyhow::Result<()> {
    const O: Address = Address::repeat_byte(0xC3);
    let sources = StaticSources::new(vec![lane(0xA1), lane(0xB2), lane(0xC3)])?;
    let holders = sources
        .holders()
        .into_iter()
        .map(|holder| crate::Holder {
            rank: match holder.provider {
                A => 9.0,
                B => 5.0,
                _ => 1.0,
            },
            role: match holder.provider {
                B => crate::SourceRole::Standby,
                O => crate::SourceRole::Origin,
                _ => crate::SourceRole::Node,
            },
            ..holder
        })
        .collect();
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), holders);
    let asked = Mutex::new(Vec::new());
    let (answered, ()) = open_first(&mut set, &policy(None), |lane| {
        let provider = provider_of(&lane);
        asked.lock().unwrap().push(provider);
        async move {
            if provider == O {
                return Ok(());
            }
            Err(rejected(VoucherRejectReason::BadSignature))
        }
    })
    .await?;
    assert_eq!(answered, O);
    assert_eq!(*asked.lock().unwrap(), vec![A, B, O]);
    Ok(())
}

/// A node that serves is the only source a fetch asks.
#[tokio::test(start_paused = true)]
async fn a_node_that_serves_keeps_the_origins_out() -> anyhow::Result<()> {
    let provider = node_and_origin()?;
    let mut set = SourceSet::new(&provider, [0; 32], Arc::default(), Vec::new());
    let (answered, ()) = open_first(&mut set, &policy(None), |_| async { Ok(()) }).await?;
    assert_eq!(answered, A);
    assert_eq!(*provider.rounds.lock().unwrap(), ["nodes"]);
    Ok(())
}

/// Every node declines, or none can be reached: a fresh discovery runs, then
/// the origin serves.
#[tokio::test(start_paused = true)]
async fn the_origin_serves_once_no_node_does() -> anyhow::Result<()> {
    let declined = || anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::Declined));
    let dead = || anyhow::anyhow!("connection lost");
    let faults: [fn() -> anyhow::Error; 2] = [declined, dead];
    for fault in faults {
        let provider = node_and_origin()?;
        let nodes = provider.nodes.clone();
        let mut set = SourceSet::new(&provider, [0; 32], Arc::default(), nodes);
        let (answered, ()) = open_first(&mut set, &policy(None), |lane| async move {
            if provider_of(&lane) == A {
                return Err(fault());
            }
            Ok(())
        })
        .await?;
        assert_eq!(answered, B);
        assert_eq!(*provider.rounds.lock().unwrap(), ["nodes", "origins"]);
    }
    Ok(())
}

/// The node refuses the pool's funds. The origins are asked before the funding
/// step, which sends a transaction: an origin that serves saves it, and one
/// that refuses the funds too leaves one step, after its round.
#[tokio::test(start_paused = true)]
async fn the_origins_come_before_a_funding_step() -> anyhow::Result<()> {
    for origin_serves in [true, false] {
        let provider = node_and_origin()?;
        let nodes = provider.nodes.clone();
        let mut set = SourceSet::new(&provider, [0; 32], Arc::default(), nodes);
        let funder = FakeFunder::new(Recovery::ToppedUp(U256::from(u128::MAX)));
        let (answered, ()) = first_open(
            &mut set,
            &policy(None),
            &funder,
            &RecoveryGate::new(),
            None,
            None,
            |lane| {
                let topped_up = !funder.calls().is_empty();
                let rounds = provider.rounds.lock().unwrap().clone();
                async move {
                    if topped_up {
                        assert!(rounds.contains(&"origins"), "{rounds:?}");
                        return Ok(());
                    }
                    if origin_serves && provider_of(&lane) == B {
                        return Ok(());
                    }
                    Err(anyhow::Error::new(UpstreamRefused::mid_stream(
                        StreamError::Unfunded,
                    )))
                }
            },
        )
        .await?;
        assert_eq!(answered, if origin_serves { B } else { A });
        assert_eq!(funder.calls().len(), usize::from(!origin_serves));
    }
    Ok(())
}

/// The origin declines too: the open ends with the refusal, and says the
/// origins were asked.
#[tokio::test(start_paused = true)]
async fn an_open_the_origins_refuse_too_ends_and_says_so() -> anyhow::Result<()> {
    let provider = node_and_origin()?;
    let nodes = provider.nodes.clone();
    let mut set = SourceSet::new(&provider, [0; 32], Arc::default(), nodes);
    let err = open_first(&mut set, &policy(None), |_| async {
        Err::<(), _>(anyhow::Error::new(UpstreamRefused::mid_stream(
            StreamError::Declined,
        )))
    })
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("every source declined"))?;
    assert!(
        err.downcast_ref::<crate::NoNodeWillServe>().is_some(),
        "{err:#}"
    );
    assert!(format!("{err:#}").contains("origins were asked"), "{err:#}");
    Ok(())
}

/// A fetch that gives up says what the origins did.
#[tokio::test(start_paused = true)]
async fn a_fetch_that_gives_up_names_the_origins() -> anyhow::Result<()> {
    let mut provider = node_and_origin()?;
    provider.nodes.clear();
    provider.origins.clear();
    let mut set = SourceSet::new(&provider, [0; 32], Arc::default(), Vec::new());
    let stop = policy(Some(Duration::from_mins(1)));
    let err = open_first(&mut set, &stop, |_| async { Ok(()) })
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("nobody serves"))?;
    assert!(err.downcast_ref::<GaveUp>().is_some(), "{err:#}");
    assert!(
        err.downcast_ref::<crate::OriginsNote>()
            .is_some_and(|note| note.to_string().contains("origins were asked")),
        "{err:#}"
    );
    Ok(())
}

/// A slow discovery does not hold the open up: a source that cools while
/// it runs is tried again once its cooldown ends.
#[tokio::test(start_paused = true)]
async fn a_cooled_source_answers_while_discovery_hangs() -> anyhow::Result<()> {
    let lanes = StaticSources::new(vec![lane(0xA1)])?;
    let holders = lanes.holders();
    let provider = ScriptedDiscovery {
        lanes,
        answers: Mutex::new(std::collections::VecDeque::new()),
        discoveries: AtomicU32::new(0),
    };
    let mut set = SourceSet::new(&provider, [0; 32], Arc::default(), holders);
    let calls = AtomicU32::new(0);
    let (answered, ()) = open_first(&mut set, &policy(Some(Duration::from_mins(1))), |_| {
        let call = calls.fetch_add(1, Ordering::SeqCst);
        async move {
            if call == 0 {
                anyhow::bail!("connection reset");
            }
            Ok(())
        }
    })
    .await?;
    assert_eq!(answered, A);
    assert_eq!(provider.discoveries.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_source_that_faults_once_answers_after_it_cools() -> anyhow::Result<()> {
    let sources = StaticSources::new(vec![lane(0xA1)])?;
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), sources.holders());
    let calls = AtomicU32::new(0);
    let (provider, size) = open_first(&mut set, &policy(None), |_lane| {
        let call = calls.fetch_add(1, Ordering::SeqCst);
        async move {
            if call == 0 {
                anyhow::bail!("connection reset");
            }
            Ok(1024u64)
        }
    })
    .await?;
    assert_eq!((provider, size), (A, 1024));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(set.cached_lane(A).is_some(), "the lane stays cached");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_faulting_source_moves_the_open_to_the_next_one() -> anyhow::Result<()> {
    let sources = StaticSources::new(vec![lane(0xA1), lane(0xB2)])?;
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), sources.holders());
    let (provider, ()) = open_first(&mut set, &policy(None), |lane| async move {
        if provider_of(&lane) == A {
            anyhow::bail!("connection reset");
        }
        Ok(())
    })
    .await?;
    assert_eq!(provider, B);
    Ok(())
}

fn rejected(reason: VoucherRejectReason) -> anyhow::Error {
    anyhow::Error::new(UpstreamVoucherRejected {
        reason,
        bundle: None,
    })
}

/// A rejection that no heal took declines its source only. Once every
/// source declined, the open ends with "no node will serve this", naming
/// the reason (ADR 039 §Failure handling).
#[tokio::test(start_paused = true)]
async fn every_source_declining_ends_the_open() -> anyhow::Result<()> {
    let reason = VoucherRejectReason::AmountRegression;
    let sources = StaticSources::new(vec![lane(0xA1), lane(0xB2)])?;
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), sources.holders());
    let err = open_first(&mut set, &policy(None), |_lane| async move {
        Err::<(), _>(rejected(reason))
    })
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("{reason:?} from every source must end the open"))?;
    let stop = err
        .downcast_ref::<crate::NoNodeWillServe>()
        .ok_or_else(|| anyhow::anyhow!("expected NoNodeWillServe, got {err:#}"))?;
    assert_eq!(
        stop.reasons,
        vec![crate::source_set::DeclineReason::Voucher(reason)]
    );
    Ok(())
}

/// A rejection that healed the lane ledger past the resume budget cools
/// only its source, so the open moves to the next one.
#[tokio::test(start_paused = true)]
async fn a_rejection_healed_past_the_budget_moves_the_open() -> anyhow::Result<()> {
    let sources = StaticSources::new(vec![lane(0xA1), lane(0xB2)])?;
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), sources.holders());
    let (provider, ()) = open_first(&mut set, &policy(None), |lane| async move {
        if provider_of(&lane) == A {
            return Err(rejected(VoucherRejectReason::UnderFold).context(HealExhausted));
        }
        Ok(())
    })
    .await?;
    assert_eq!(provider, B);
    Ok(())
}

/// Pull-through targets (not discovered holders) that each say `NotFound`
/// often enough are absent, and the open ends.
#[tokio::test(start_paused = true)]
async fn every_source_saying_not_found_ends_with_no_source_has_blob() -> anyhow::Result<()> {
    let sources = StaticSources::new(vec![lane(0xA1), lane(0xB2)])?.undiscovered();
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), sources.holders());
    let err = open_first(&mut set, &policy(None), |_lane| async {
        Err::<(), _>(not_found())
    })
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("an absent blob must end the open"))?;
    assert!(err.downcast_ref::<NoSourceHasBlob>().is_some(), "{err:#}");
    Ok(())
}

/// A sole discovered holder that says `NotFound` twice (a load shed, say) and
/// then answers is waited for, not marked absent.
#[tokio::test(start_paused = true)]
async fn a_discovered_holder_saying_not_found_twice_then_answers() -> anyhow::Result<()> {
    let sources = StaticSources::new(vec![lane(0xA1)])?;
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), sources.holders());
    let calls = AtomicU32::new(0);
    let (provider, ()) = open_first(&mut set, &policy(None), |_lane| {
        let call = calls.fetch_add(1, Ordering::SeqCst);
        async move {
            if call < 2 {
                return Err(not_found());
            }
            Ok(())
        }
    })
    .await?;
    assert_eq!(provider, A);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn it_gives_up_after_the_limit_without_an_answer() -> anyhow::Result<()> {
    let sources = StaticSources::new(vec![lane(0xA1)])?;
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), sources.holders());
    let limit = Duration::from_mins(3);
    let start = tokio::time::Instant::now();
    let err = open_first(&mut set, &policy(Some(limit)), |_lane| async {
        Err::<(), _>(anyhow::anyhow!("connection reset"))
    })
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("a source that never answers must give up"))?;
    assert_eq!(err.downcast_ref::<GaveUp>(), Some(&GaveUp { idle: limit }));
    assert_eq!(tokio::time::Instant::now() - start, limit);
    Ok(())
}

fn unfunded() -> anyhow::Error {
    anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::Unfunded))
}

/// A sole source that refuses the deposit `Unfunded` brings the open to the
/// fetch's one funding recovery point: the step tops the pool up, the raised
/// deposit reaches the lane, and the source answers at it.
#[tokio::test(start_paused = true)]
async fn an_unfunded_sole_source_answers_after_a_recovery_step() -> anyhow::Result<()> {
    let sources = StaticSources::new(vec![lane(0xA1)])?;
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), sources.holders());
    let funder = FakeFunder::new(Recovery::ToppedUp(U256::from(2_000u32)));
    let gate = RecoveryGate::new();
    let (provider, ()) = first_open(
        &mut set,
        &policy(None),
        &funder,
        &gate,
        None,
        None,
        |lane| async move {
            if lane.ctx.lock().unwrap().deposit < U256::from(2_000u32) {
                return Err(unfunded());
            }
            Ok(())
        },
    )
    .await?;
    assert_eq!(provider, A);
    assert_eq!(funder.calls(), vec![U256::from(1_000u32)]);
    Ok(())
}

/// A step that sends no top-up leaves the deposit where it is. The open then
/// asks the source again through the settle window, and takes no second step.
#[tokio::test(start_paused = true)]
async fn an_unfunded_source_is_asked_again_after_a_step_that_sent_nothing() -> anyhow::Result<()> {
    let (outcome, funder, calls) = open_after_settling(Some(3)).await?;
    assert_eq!(outcome?, A);
    assert_eq!(calls, 4, "three refusals and the answer");
    assert_eq!(funder.calls().len(), 1, "one step");
    Ok(())
}

/// A source that refuses through the whole settle window ends the open, and
/// the end says that the step sent nothing.
#[tokio::test(start_paused = true)]
async fn a_settled_source_that_keeps_refusing_ends_funding_needed() -> anyhow::Result<()> {
    let start = tokio::time::Instant::now();
    let (outcome, funder, calls) = open_after_settling(None).await?;
    let err = outcome
        .err()
        .ok_or_else(|| anyhow::anyhow!("the open must end"))?;
    assert!(
        err.downcast_ref::<crate::NoAffordableSource>().is_some(),
        "{err:#}"
    );
    assert!(format!("{err:#}").contains("sent no top-up"), "{err:#}");
    assert!(start.elapsed() >= crate::recovery::RECOVERY_SETTLE);
    assert!(calls > 2, "asked again through the window: {calls}");
    assert_eq!(funder.calls().len(), 1, "one step");
    Ok(())
}

/// Open a sole source that refuses `Unfunded` `refusals` times (always, when
/// `None`), with a funder whose step settles at the deposit the lane already
/// has. Also returns the funder and how often the source was asked.
async fn open_after_settling(
    refusals: Option<u32>,
) -> anyhow::Result<(anyhow::Result<Address>, FakeFunder, u32)> {
    let sources = StaticSources::new(vec![lane(0xA1)])?;
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), sources.holders());
    let deposit = U256::from(1_000u32);
    let funder = FakeFunder::new(Recovery::Settled(crate::Settled {
        deposit,
        remaining: deposit,
        working_deposit: deposit,
        unread: None,
    }));
    let calls = AtomicU32::new(0);
    let opened = first_open(
        &mut set,
        &policy(None),
        &funder,
        &RecoveryGate::new(),
        None,
        None,
        |_lane| {
            let call = calls.fetch_add(1, Ordering::SeqCst);
            async move {
                if refusals.is_none_or(|refusals| call < refusals) {
                    return Err(unfunded());
                }
                Ok(())
            }
        },
    )
    .await;
    let calls = calls.load(Ordering::SeqCst);
    Ok((opened.map(|(provider, ())| provider), funder, calls))
}

/// A funder with no way to add funds (a delegated signer with no funder)
/// ends the open "funding needed" once the sole source refuses `Unfunded`.
#[tokio::test(start_paused = true)]
async fn an_unfunded_source_with_no_funding_path_ends_funding_needed() -> anyhow::Result<()> {
    let sources = StaticSources::new(vec![lane(0xA1)])?;
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), sources.holders());
    let err = open_first(&mut set, &policy(None), |_lane| async {
        Err::<(), _>(unfunded())
    })
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("an unfunded sole source must end the open"))?;
    assert!(
        err.downcast_ref::<crate::NoAffordableSource>().is_some(),
        "{err:#}"
    );
    Ok(())
}

/// A bundle entry's first open sees a sibling entry's step: the sibling
/// raised the deposit on the lane context the run's registry shares, so the
/// open takes no step of its own and asks the source again at the new
/// deposit.
#[tokio::test(start_paused = true)]
async fn a_first_open_sees_a_sibling_entrys_step() -> anyhow::Result<()> {
    let sources = StaticSources::new(vec![lane(0xA1)])?;
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), sources.holders());
    let funder = FakeFunder::new(Recovery::Unavailable);
    let gate = RecoveryGate::new();
    let (provider, ()) = first_open(
        &mut set,
        &policy(None),
        &funder,
        &gate,
        None,
        None,
        |lane| {
            async move {
                let mut ctx = lane.ctx.lock().unwrap();
                if ctx.deposit < U256::from(2_000u32) {
                    // The sibling's step lands while this open is refused.
                    ctx.deposit = U256::from(2_000u32);
                    return Err(unfunded());
                }
                Ok(())
            }
        },
    )
    .await?;
    assert_eq!(provider, A);
    assert!(funder.calls().is_empty(), "no step of its own");
    Ok(())
}

/// A sibling bundle entry's lane priced source A out at `1_000`. This entry has
/// built no lane, so its own view of the deposit is zero.
fn priced_out_by_a_sibling() -> Arc<crate::PeerHealth> {
    let health = Arc::new(crate::PeerHealth::default());
    health.record(
        A,
        crate::Fault::Unaffordable,
        tokio::time::Instant::now(),
        U256::from(1_000u32),
    );
    health
}

/// A bundle entry that has built no lane finds its only source priced out by
/// a sibling entry, whose step already topped the pool up. The entry takes
/// that step as its own pass, and runs no step: the run's step is spent.
#[tokio::test(start_paused = true)]
async fn an_entry_with_no_lane_takes_a_siblings_top_up() -> anyhow::Result<()> {
    let gate = RecoveryGate::new();
    let sibling = FakeFunder::new(Recovery::ToppedUp(U256::from(2_000u32)));
    let mut top_ups = gate.top_ups();
    let seen = U256::from(1_000u32);
    let _ = gate
        .step(&sibling, seen, &mut top_ups, || seen, U256::ZERO)
        .await;

    let sources = StaticSources::new(vec![lane(0xA1)])?;
    let mut set = SourceSet::new(
        &sources,
        [0; 32],
        priced_out_by_a_sibling(),
        sources.holders(),
    );
    let funder = FakeFunder::new(Recovery::Unavailable);
    let (provider, ()) = first_open(
        &mut set,
        &policy(None),
        &funder,
        &gate,
        None,
        None,
        |_| async { Ok(()) },
    )
    .await?;
    assert_eq!(provider, A);
    assert!(funder.calls().is_empty(), "no step of its own");
    Ok(())
}

/// A bundle entry that has built no lane runs the run's first step at the
/// deposit a sibling priced its source out at, not at its own zero view: the
/// step tops up against that deposit's remainder.
#[tokio::test(start_paused = true)]
async fn an_entry_with_no_lane_steps_at_the_siblings_deposit() -> anyhow::Result<()> {
    let sources = StaticSources::new(vec![lane(0xA1)])?;
    let mut set = SourceSet::new(
        &sources,
        [0; 32],
        priced_out_by_a_sibling(),
        sources.holders(),
    );
    let funder = FakeFunder::new(Recovery::ToppedUp(U256::from(2_000u32)));
    let gate = RecoveryGate::new();
    let (provider, ()) = first_open(
        &mut set,
        &policy(None),
        &funder,
        &gate,
        None,
        None,
        |_| async { Ok(()) },
    )
    .await?;
    assert_eq!(provider, A);
    assert_eq!(funder.calls(), vec![U256::from(1_000u32)]);
    Ok(())
}

/// A slot holding a fresh key's capability, capped at `spending_cap`, a day
/// from expiry, with no wait for a swap.
fn delegate_slot(spending_cap: u64) -> crate::CredentialSlot {
    let signer = alloy::signers::local::PrivateKeySigner::random();
    let capability = decdn_incentive::Capability {
        signer: signer.address(),
        spending_cap,
        pool_id: alloy::primitives::B256::repeat_byte(0x11),
        expiry: crate::credential::unix_now() + 24 * 60 * 60,
    }
    .sign(
        &signer,
        &decdn_incentive::operator_registry_domain(1, Address::ZERO),
    )
    .unwrap();
    crate::CredentialSlot::new(Arc::new(signer), capability)
        .unwrap()
        .with_swap_wait(Duration::ZERO)
}

/// A delegated first open (a pinned node, no size hint) ends with the same
/// typed outcome as the acquire loop: a refused capability needs a new one,
/// and a refused pool under a healthy capability names the publisher's pool.
#[tokio::test(start_paused = true)]
async fn a_delegated_first_open_ends_with_a_typed_funding_needed() -> anyhow::Result<()> {
    let pool = alloy::primitives::B256::repeat_byte(0x11);
    let cases: [(fn() -> anyhow::Error, crate::FundingNeeded); 2] = [
        (
            || {
                anyhow::Error::new(UpstreamVoucherRejected {
                    reason: VoucherRejectReason::SpendingCapExhausted,
                    bundle: None,
                })
            },
            crate::FundingNeeded::NewCapability {
                pool,
                cause: crate::CapabilityCause::Refused,
            },
        ),
        (unfunded, crate::FundingNeeded::PublisherPool { pool }),
    ];
    for (refusal, expected) in cases {
        let sources = StaticSources::new(vec![lane(0xA1)])?;
        let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), sources.holders());
        let funder = FakeFunder::new(Recovery::Unavailable);
        let slot = delegate_slot(1_000);
        let err = first_open(
            &mut set,
            &policy(None),
            &funder,
            &RecoveryGate::new(),
            Some(&slot),
            None,
            |_lane| async move { Err::<(), _>(refusal()) },
        )
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("a refused delegate must end the open"))?;
        assert_eq!(
            err.downcast_ref::<crate::FundingNeeded>(),
            Some(&expected),
            "{err:#}"
        );
        assert!(funder.calls().is_empty(), "a delegate tops nothing up");
        let asks = matches!(expected, crate::FundingNeeded::NewCapability { .. });
        assert_eq!(
            slot.funding_events().borrow().is_some(),
            asks,
            "it asks for the capability it waits for"
        );
    }
    Ok(())
}

/// Register a lane of `signer` at `provider` in `run`, on `slot`'s pool: built
/// on the recorded `prior`, and signed up to `committed` since.
fn register_spend(
    run: &LaneLedgers,
    slot: &crate::CredentialSlot,
    signer: &Arc<alloy::signers::local::PrivateKeySigner>,
    provider: Address,
    prior: u64,
    committed: u64,
) {
    let mut ctx = ctx_with(0, U256::from(1_000_000u32));
    ctx.pool_id = slot.pool_id();
    ctx.provider = provider;
    ctx.client_signer = Arc::clone(signer);
    ctx.prior_amount = U256::from(prior);
    run.get_or_insert(
        LaneKey {
            pool_id: slot.pool_id(),
            signer: signer.address(),
            provider,
        },
        || LaneHandle {
            ledger: Arc::new(PoolLedger::new(Cumulative {
                bytes: U256::from(1u32),
                amount: U256::from(committed),
            })),
            ctx: Arc::new(Mutex::new(ctx)),
        },
    );
}

/// The [`crate::FundingNeeded`] a delegated first open of `run` ends with, at
/// one node that refuses it `Unfunded`.
async fn unfunded_in_run(
    slot: &crate::CredentialSlot,
    run: &LaneLedgers,
) -> anyhow::Result<crate::FundingNeeded> {
    let sources = StaticSources::new(vec![lane(0xA1)])?;
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), sources.holders());
    let err = first_open(
        &mut set,
        &policy(None),
        &FakeFunder::new(Recovery::Unavailable),
        &RecoveryGate::new(),
        Some(slot),
        Some(run),
        |_lane| async move { Err::<(), _>(unfunded()) },
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("an unfunded delegate must end the open"))?;
    err.downcast_ref::<crate::FundingNeeded>()
        .copied()
        .ok_or(err)
}

/// A cap the run spent at a node this open never asks counts as spent: the
/// other entries' lanes are in the run's registry. An `Unfunded` refusal does
/// not say whether the cap or the pool ran out.
#[tokio::test(start_paused = true)]
async fn a_cap_spent_at_another_node_of_the_run_needs_a_new_capability() -> anyhow::Result<()> {
    let slot = delegate_slot(1_000);
    let run = LaneLedgers::new();
    register_spend(&run, &slot, &slot.current().signer, B, 0, 1_000);
    assert_eq!(
        unfunded_in_run(&slot, &run).await?,
        crate::FundingNeeded::NewCapability {
            pool: slot.pool_id(),
            cause: crate::CapabilityCause::CapSpent,
        }
    );
    Ok(())
}

/// Only what the current key signed counts against its cap, and each amount
/// once. A key the run swapped out spent its own cap, and a lane resumed from a
/// recorded amount adds only what it signed past that record.
#[tokio::test(start_paused = true)]
async fn spend_of_another_key_or_already_recorded_leaves_the_cap_alone() -> anyhow::Result<()> {
    let slot = delegate_slot(10_000);
    let current = slot.current().signer;
    let old_key = Arc::new(alloy::signers::local::PrivateKeySigner::random());

    let swapped = LaneLedgers::new();
    register_spend(&swapped, &slot, &old_key, B, 0, 10_000);
    // 5_500 spent in all; the recorded 5_000 counted twice would spend the cap.
    let resumed = LaneLedgers::new();
    slot.record_spend(current.address(), U256::from(5_000u32));
    register_spend(&resumed, &slot, &current, B, 5_000, 5_500);

    for (name, run) in [("an old key", swapped), ("a resumed lane", resumed)] {
        assert_eq!(
            unfunded_in_run(&slot, &run).await?,
            crate::FundingNeeded::PublisherPool {
                pool: slot.pool_id(),
            },
            "{name}"
        );
    }
    Ok(())
}

/// A provider that builds its lanes, on `A` and `B`, from the credential slot's
/// current credential.
struct SlotLane(crate::CredentialSlot);

impl crate::SourceProvider for SlotLane {
    type Source = ScriptedSource;

    fn discover(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn connect<'a>(
        &'a self,
        holder: &'a crate::Holder,
        _ended: &'a tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        let credential = self.0.current();
        let built = lane(if holder.provider == A { 0xA1 } else { 0xB2 });
        {
            let mut ctx = built.ctx.lock().unwrap();
            ctx.pool_id = credential.capability.capability.pool_id;
            ctx.client_signer = credential.signer;
            ctx.capability = Some(credential.capability);
        }
        Box::pin(async move { Ok(built) })
    }
}

/// Swap a capability of 2,000 for `signer` into `slot`.
fn raise(slot: &crate::CredentialSlot, signer: Arc<alloy::signers::local::PrivateKeySigner>) {
    let raised = decdn_incentive::Capability {
        signer: signer.address(),
        spending_cap: 2_000,
        ..slot.current().capability.capability
    }
    .sign(
        &*signer,
        &decdn_incentive::operator_registry_domain(1, Address::ZERO),
    )
    .unwrap();
    slot.swap(signer, raised).unwrap();
}

/// A first open whose capability nodes refuse waits for a swap, and goes on
/// under the new capability as soon as it comes: on the lane it has for the
/// same key, and on a new lane for a new one.
#[tokio::test(start_paused = true)]
async fn a_swap_inside_the_wait_resumes_the_first_open() -> anyhow::Result<()> {
    for same_key in [false, true] {
        let slot = delegate_slot(1_000).with_swap_wait(Duration::from_mins(1));
        let sources = SlotLane(slot.clone());
        let holder = crate::Holder {
            provider: A,
            coverage: None,
            rank: 0.0,
            discovered_holder: true,
            role: crate::SourceRole::Node,
            over_limit: None,
        };
        let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), vec![holder]);
        let (funder, gate) = (FakeFunder::new(Recovery::Unavailable), RecoveryGate::new());
        let stop = policy(None);
        let started = tokio::time::Instant::now();
        let open = first_open(
            &mut set,
            &stop,
            &funder,
            &gate,
            Some(&slot),
            None,
            |lane| async move {
                let ctx = lane.ctx.lock().unwrap();
                let cap = ctx.capability.as_ref().unwrap().capability.spending_cap;
                if cap < 2_000 {
                    return Err(anyhow::Error::new(UpstreamVoucherRejected {
                        reason: VoucherRejectReason::SpendingCapExhausted,
                        bundle: None,
                    }));
                }
                Ok(cap)
            },
        );
        let swap = async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            let signer = if same_key {
                slot.current().signer
            } else {
                Arc::new(alloy::signers::local::PrivateKeySigner::random())
            };
            raise(&slot, signer);
        };
        let (opened, ()) = tokio::join!(open, swap);
        assert_eq!(opened?, (A, 2_000), "same key: {same_key}");
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "same key: {same_key}: the swap ends the wait at once"
        );
    }
    Ok(())
}

/// A halt ends a first open's wait for a swap at once, as it ends
/// [`crate::acquire`]'s.
#[tokio::test(start_paused = true)]
async fn a_halt_ends_the_wait_for_a_swap() -> anyhow::Result<()> {
    let slot = delegate_slot(1_000).with_swap_wait(Duration::from_mins(1));
    let sources = StaticSources::new(vec![lane(0xA1)])?;
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), sources.holders());
    let (funder, gate) = (FakeFunder::new(Recovery::Unavailable), RecoveryGate::new());
    let stop = policy(None);
    let started = tokio::time::Instant::now();
    let open = first_open(
        &mut set,
        &stop,
        &funder,
        &gate,
        Some(&slot),
        None,
        |_lane| async move {
            Err::<(), _>(anyhow::Error::new(UpstreamVoucherRejected {
                reason: VoucherRejectReason::SpendingCapExhausted,
                bundle: None,
            }))
        },
    );
    let halt = async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        stop.halt();
    };
    let (opened, ()) = tokio::join!(open, halt);
    let err = opened.err().ok_or_else(|| anyhow::anyhow!("must stop"))?;
    assert!(
        err.downcast_ref::<crate::stop::Halted>().is_some(),
        "{err:#}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "the halt ends the wait, after {:?}",
        started.elapsed()
    );
    Ok(())
}

/// A refusal of the old credential can reach a first open after the swap that
/// replaced it, and after the open has taken the swap: here a source that came
/// back from its cooldown woke it. The refusal says nothing about the new
/// credential, so the source is asked again under it. Any other fault counts
/// whenever it comes: a fatal one ends the open.
#[tokio::test(start_paused = true)]
async fn a_refusal_of_the_old_credential_after_a_swap_is_not_charged() -> anyhow::Result<()> {
    let oversize = || {
        anyhow::Error::new(crate::BlobTooLarge {
            reached: 2,
            ceiling: 1,
        })
    };
    let cases: [(fn() -> anyhow::Error, bool); 3] = [
        (unfunded, true),
        (|| rejected(VoucherRejectReason::SpendingCapExhausted), true),
        (oversize, false),
    ];
    for (refusal, asked_again) in cases {
        let slot = delegate_slot(1_000);
        let sources = SlotLane(slot.clone());
        let holders = [(B, 0.0), (A, 1.0)].map(|(provider, rank)| crate::Holder {
            provider,
            coverage: None,
            rank,
            discovered_holder: true,
            role: crate::SourceRole::Node,
            over_limit: None,
        });
        let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), holders.to_vec());
        let (funder, gate) = (FakeFunder::new(Recovery::Unavailable), RecoveryGate::new());
        let stop = policy(Some(Duration::from_mins(1)));
        let open = first_open(
            &mut set,
            &stop,
            &funder,
            &gate,
            Some(&slot),
            None,
            |lane| async move {
                if provider_of(&lane) == B {
                    anyhow::bail!("the connection was lost");
                }
                let cap = {
                    let ctx = lane.ctx.lock().unwrap();
                    ctx.capability.as_ref().unwrap().capability.spending_cap
                };
                // The old capability's refusal comes after the swap, and after
                // B's cooldown.
                if cap < 2_000 {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    return Err(refusal());
                }
                Ok(cap)
            },
        );
        let swap = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            raise(&slot, slot.current().signer);
        };
        let (opened, ()) = tokio::join!(open, swap);
        if asked_again {
            assert_eq!(opened?, (A, 2_000));
        } else {
            assert!(opened.is_err_and(|e| e.downcast_ref::<crate::BlobTooLarge>().is_some()));
        }
    }
    Ok(())
}

/// Static lanes whose builds each take `delay`, then end with `fail` when it
/// is set: a build still in flight when the open stops. Each build records
/// whether its open had ended as it started and as it finished, in `ends`.
struct SlowBuilds {
    lanes: StaticSources<ScriptedSource>,
    delay: Duration,
    fail: Option<fn() -> anyhow::Error>,
    connects: AtomicU32,
    ends: std::sync::Mutex<Vec<(bool, bool)>>,
}

impl crate::SourceProvider for SlowBuilds {
    type Source = ScriptedSource;

    fn discover(&self, hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        self.lanes.discover(hash)
    }

    fn connect<'a>(
        &'a self,
        holder: &'a crate::Holder,
        ended: &'a tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        self.connects.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let at_start = ended.is_cancelled();
            tokio::time::sleep(self.delay).await;
            self.ends
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push((at_start, ended.is_cancelled()));
            match self.fail {
                Some(fail) => Err(fail()),
                None => self.lanes.connect(holder, ended).await,
            }
        })
    }
}

fn slow_builds(fail: Option<fn() -> anyhow::Error>) -> anyhow::Result<SlowBuilds> {
    Ok(SlowBuilds {
        lanes: StaticSources::new(vec![lane(0xA1)])?,
        delay: Duration::from_secs(20),
        fail,
        connects: AtomicU32::new(0),
        ends: std::sync::Mutex::default(),
    })
}

/// A lane build's escrow that no record credits: tx `0xab…`.
fn escrow() -> anyhow::Error {
    crate::buyer_pool::escrowed_but_untracked(
        "pool 0x01 topped up by 5 µUSDC",
        alloy::primitives::TxHash::repeat_byte(0xab),
        "disk full",
    )
}

/// #2509: the give-up does not drop a lane build in flight: the open awaits
/// it, then gives up. The open ends for the build first (#2513), so one that
/// reaches its `openPool` or `topUp` in the drain sends none.
#[tokio::test(start_paused = true)]
async fn a_give_up_awaits_the_lane_build_in_flight() -> anyhow::Result<()> {
    let provider = slow_builds(None)?;
    let mut set = SourceSet::new(&provider, [0; 32], Arc::default(), provider.lanes.holders());
    let start = tokio::time::Instant::now();
    let err = open_first(
        &mut set,
        &policy(Some(Duration::from_secs(5))),
        |_lane| async { anyhow::Ok(()) },
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("the open must give up"))?;
    assert!(err.downcast_ref::<GaveUp>().is_some(), "{err:#}");
    assert_eq!(tokio::time::Instant::now() - start, provider.delay);
    assert_eq!(
        *provider
            .ends
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        [(false, true)],
        "the build started in the open and ended in the drain"
    );
    Ok(())
}

/// #2509: a lane build that escrows USDC no record credits after the give-up
/// wins over it, so the caller does not rerun into a second escrow.
#[tokio::test(start_paused = true)]
async fn a_late_builds_escrow_wins_over_the_give_up() -> anyhow::Result<()> {
    let provider = slow_builds(Some(escrow))?;
    let mut set = SourceSet::new(&provider, [0; 32], Arc::default(), provider.lanes.holders());
    let err = open_first(
        &mut set,
        &policy(Some(Duration::from_secs(5))),
        |_lane| async { anyhow::Ok(()) },
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("the open must fail"))?;
    assert!(err.downcast_ref::<GaveUp>().is_none(), "{err:#}");
    assert!(crate::fault::carries_untracked_escrow(&err), "{err:#}");
    let text = format!("{err:#}");
    assert!(
        text.contains(&alloy::primitives::TxHash::repeat_byte(0xab).to_string()),
        "{text}"
    );
    assert!(text.contains("no progress"), "{text}");
    Ok(())
}

/// #2509: an open whose pull a sibling already ended builds no lane.
#[tokio::test(start_paused = true)]
async fn a_halted_open_builds_no_lane() -> anyhow::Result<()> {
    let provider = slow_builds(None)?;
    let mut set = SourceSet::new(&provider, [0; 32], Arc::default(), provider.lanes.holders());
    let stop = policy(None);
    stop.halt();
    let err = open_first(&mut set, &stop, |_lane| async { anyhow::Ok(()) })
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("a halted open must fail"))?;
    assert!(
        err.downcast_ref::<crate::stop::Halted>().is_some(),
        "{err:#}"
    );
    assert_eq!(provider.connects.load(Ordering::SeqCst), 0);
    Ok(())
}

/// A funder whose step takes `delay`, then ends with `outcome`, and records
/// that it ended.
struct SlowFunder {
    delay: Duration,
    outcome: Recovery,
    done: std::sync::atomic::AtomicBool,
}

impl crate::Funder for SlowFunder {
    fn recover(&self, _remaining: U256) -> crate::SourceFuture<'_, Recovery> {
        Box::pin(async move {
            tokio::time::sleep(self.delay).await;
            self.done.store(true, Ordering::SeqCst);
            Ok(self.outcome.clone())
        })
    }

    fn pool_spent(&self) -> Option<U256> {
        None
    }
}

fn slow_top_up() -> SlowFunder {
    SlowFunder {
        delay: Duration::from_secs(20),
        outcome: Recovery::ToppedUp(U256::from(2_000u32)),
        done: std::sync::atomic::AtomicBool::new(false),
    }
}

/// Open the sole lane, which refuses `Unfunded` below a 2 000 deposit, through
/// `funder` on `stop`, which a sibling halts `halt_after` into the open.
async fn open_unfunded(
    funder: &SlowFunder,
    stop: &StopPolicy,
    halt_after: Option<Duration>,
) -> anyhow::Result<(Address, ())> {
    let sources = StaticSources::new(vec![lane(0xA1)])?;
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), sources.holders());
    let gate = RecoveryGate::new();
    let halt = async {
        if let Some(after) = halt_after {
            tokio::time::sleep(after).await;
            stop.halt();
        }
    };
    let open = |lane: Arc<StreamCandidate<ScriptedSource>>| async move {
        if lane.ctx.lock().unwrap().deposit < U256::from(2_000u32) {
            return Err(unfunded());
        }
        Ok(())
    };
    let (opened, ()) = tokio::join!(
        first_open(&mut set, stop, funder, &gate, None, None, open),
        halt
    );
    opened
}

/// #2509: a give-up during a funding recovery step lets the step run to its
/// outcome, and the open answers at the raised deposit.
#[tokio::test(start_paused = true)]
async fn a_give_up_lets_the_recovery_step_in_flight_finish() -> anyhow::Result<()> {
    let funder = slow_top_up();
    let start = tokio::time::Instant::now();
    let (provider, ()) =
        open_unfunded(&funder, &policy(Some(Duration::from_secs(5))), None).await?;
    assert!(
        funder.done.load(Ordering::SeqCst),
        "the step ran to its end"
    );
    assert_eq!(provider, A);
    assert_eq!(tokio::time::Instant::now() - start, funder.delay);
    Ok(())
}

/// #2509: a halt during a funding recovery step lets the step run to its
/// outcome, then ends the open.
#[tokio::test(start_paused = true)]
async fn a_halt_lets_the_recovery_step_in_flight_finish() -> anyhow::Result<()> {
    let funder = slow_top_up();
    let start = tokio::time::Instant::now();
    let err = open_unfunded(&funder, &policy(None), Some(Duration::from_secs(1)))
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("a halted open must fail"))?;
    assert!(
        err.downcast_ref::<crate::stop::Halted>().is_some(),
        "{err:#}"
    );
    assert!(
        funder.done.load(Ordering::SeqCst),
        "the step ran to its end"
    );
    assert_eq!(tokio::time::Instant::now() - start, funder.delay);
    Ok(())
}

/// #2509: a halt ends an open that waits on a header that never comes.
#[tokio::test(start_paused = true)]
async fn a_halt_ends_an_open_parked_on_its_header() -> anyhow::Result<()> {
    let sources = StaticSources::new(vec![lane(0xA1)])?;
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), sources.holders());
    let stop = policy(None);
    let start = tokio::time::Instant::now();
    let halt = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        stop.halt();
    };
    let opened = open_first(&mut set, &stop, |_lane| {
        std::future::pending::<anyhow::Result<()>>()
    });
    let (opened, ()) =
        tokio::time::timeout(Duration::from_mins(1), async { tokio::join!(opened, halt) }).await?;
    let err = opened
        .err()
        .ok_or_else(|| anyhow::anyhow!("a halted open must fail"))?;
    assert!(
        err.downcast_ref::<crate::stop::Halted>().is_some(),
        "{err:#}"
    );
    assert_eq!(tokio::time::Instant::now() - start, Duration::from_secs(1));
    Ok(())
}

/// Lanes whose first discovery finds `found` at once and leaves `late` pending.
struct LaterRound {
    lanes: StaticSources<ScriptedSource>,
    found: Mutex<Vec<crate::Holder>>,
    late: Mutex<Vec<crate::Holder>>,
}

impl crate::SourceProvider for LaterRound {
    type Source = ScriptedSource;

    fn discover(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        Box::pin(async { Ok(std::mem::take(&mut *self.found.lock().unwrap())) })
    }

    fn arrivals(&self) -> Option<crate::SourceStream<'_, crate::Holder>> {
        use futures_util::StreamExt as _;
        if !self.found.lock().unwrap().is_empty() {
            return None;
        }
        let late = std::mem::take(&mut *self.late.lock().unwrap());
        (!late.is_empty()).then(|| {
            Box::pin(futures_util::stream::iter(late).then(|holder| async move {
                tokio::time::sleep(Duration::from_secs(2)).await;
                holder
            })) as crate::SourceStream<'_, crate::Holder>
        })
    }

    fn connect<'a>(
        &'a self,
        holder: &'a crate::Holder,
        ended: &'a tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        self.lanes.connect(holder, ended)
    }
}

/// The answers a discovery of the open itself leaves pending are waited for.
#[tokio::test(start_paused = true)]
async fn a_discoverys_own_late_answers_are_waited_for() -> anyhow::Result<()> {
    let lanes = StaticSources::new(vec![lane(0xA1), lane(0xB2)])?;
    let (sole, late) = first_and_rest(lanes.holders());
    let provider = LaterRound {
        lanes,
        found: Mutex::new(vec![sole]),
        late: Mutex::new(late),
    };
    let mut set = SourceSet::new(&provider, [0; 32], Arc::default(), vec![]);
    let (answered, ()) = open_first(&mut set, &policy(None), |lane| async move {
        if provider_of(&lane) == A {
            return Err(rejected(VoucherRejectReason::BadSignature));
        }
        Ok(())
    })
    .await?;
    assert_eq!(answered, B);
    Ok(())
}

/// A standby whose open fails for a chain-side reason waits before it is
/// asked again.
#[tokio::test(start_paused = true)]
async fn a_standby_held_off_waits() -> anyhow::Result<()> {
    let sources = StaticSources::new(vec![lane(0xA1), lane(0xB2)])?;
    let holders = sources
        .holders()
        .into_iter()
        .map(|holder| crate::Holder {
            role: if holder.provider == B {
                crate::SourceRole::Standby
            } else {
                crate::SourceRole::Node
            },
            ..holder
        })
        .collect();
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), holders);
    let asked = AtomicU32::new(0);
    let started = tokio::time::Instant::now();
    let (answered, ()) = open_first(&mut set, &policy(None), |lane| {
        let provider = provider_of(&lane);
        let nth = if provider == B {
            asked.fetch_add(1, Ordering::SeqCst)
        } else {
            0
        };
        async move {
            if provider == A {
                return Err(rejected(VoucherRejectReason::BadSignature));
            }
            if nth == 0 {
                return Err(anyhow::Error::new(crate::fault::LaneBuildFault(
                    anyhow::anyhow!("rpc"),
                )));
            }
            Ok(())
        }
    })
    .await?;
    assert_eq!(answered, B);
    assert_eq!(started.elapsed(), crate::source_set::BUILD_RETRY_BASE);
    Ok(())
}

/// Lanes whose standbys take 30 s to build.
struct SlowStandbyBuild(StaticSources<ScriptedSource>);

impl crate::SourceProvider for SlowStandbyBuild {
    type Source = ScriptedSource;

    fn discover(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn connect<'a>(
        &'a self,
        holder: &'a crate::Holder,
        ended: &'a tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        Box::pin(async move {
            if holder.role == crate::SourceRole::Standby {
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
            self.0.connect(holder, ended).await
        })
    }
}

/// `holders`, those of provider `B` as standbys.
fn b_stands_by(holders: Vec<crate::Holder>) -> Vec<crate::Holder> {
    holders
        .into_iter()
        .map(|holder| crate::Holder {
            role: if holder.provider == B {
                crate::SourceRole::Standby
            } else {
                crate::SourceRole::Node
            },
            ..holder
        })
        .collect()
}

/// Open over `provider`, whose holder `A` resets its first open and serves the
/// next, and whose standby `B` answers an open after 30 s. Returns who
/// answered, after how long, and how many opens of `B` started.
async fn open_beside_a_slow_standby<P>(
    provider: &P,
    holders: Vec<crate::Holder>,
) -> anyhow::Result<(Address, Duration, u32)>
where
    P: crate::SourceProvider<Source = ScriptedSource>,
{
    let mut set = SourceSet::new(provider, [0; 32], Arc::default(), holders);
    let (asked_a, asked_b) = (AtomicU32::new(0), AtomicU32::new(0));
    let started = tokio::time::Instant::now();
    let (answered, ()) = open_first(&mut set, &policy(None), |lane| {
        let standby = provider_of(&lane) == B;
        let asked = if standby { &asked_b } else { &asked_a };
        let first = asked.fetch_add(1, Ordering::SeqCst) == 0;
        async move {
            if standby {
                tokio::time::sleep(Duration::from_secs(30)).await;
            } else if first {
                anyhow::bail!("connection reset");
            }
            Ok(())
        }
    })
    .await?;
    let opens = asked_b.load(Ordering::SeqCst);
    Ok((answered, started.elapsed(), opens))
}

/// A standby that takes long to answer does not hold back the holder: it is
/// asked again as soon as it has cooled, beside the standby.
#[tokio::test(start_paused = true)]
async fn a_slow_standby_does_not_hold_back_a_cooled_holder() -> anyhow::Result<()> {
    let provider = StaticSources::new(vec![lane(0xA1), lane(0xB2)])?;
    let holders = b_stands_by(provider.holders());
    let (answered, after, opens) = open_beside_a_slow_standby(&provider, holders).await?;
    assert_eq!((answered, opens), (A, 1), "the standby was asked once");
    assert_eq!(after, crate::health::COOL_BASE);
    Ok(())
}

/// The same while the standby's lane still builds. The open then waits for
/// that build, which can be in the middle of an on-chain top-up.
#[tokio::test(start_paused = true)]
async fn a_slow_standby_build_does_not_hold_back_a_cooled_holder() -> anyhow::Result<()> {
    let lanes = StaticSources::new(vec![lane(0xA1), lane(0xB2)])?;
    let holders = b_stands_by(lanes.holders());
    let provider = SlowStandbyBuild(lanes);
    let (answered, _, opens) = open_beside_a_slow_standby(&provider, holders).await?;
    assert_eq!(
        (answered, opens),
        (A, 0),
        "the standby's lane was not opened"
    );
    Ok(())
}

/// A holder that arrives while a standby takes long to answer is asked at
/// once.
#[tokio::test(start_paused = true)]
async fn a_slow_standby_does_not_hold_back_a_late_holder() -> anyhow::Result<()> {
    let lanes = StaticSources::new(vec![lane(0xA1), lane(0xB2), lane(0xC3)])?;
    let mut holders = b_stands_by(lanes.holders());
    let late = holders.split_off(2);
    let late = late.into_iter().map(|h| (Duration::from_secs(1), h));
    let provider = LateAnswers::new(lanes, late.collect());
    let mut set = SourceSet::new(&provider, [0; 32], Arc::default(), holders);
    let started = tokio::time::Instant::now();
    let (answered, ()) = open_first(&mut set, &policy(None), |lane| async move {
        match provider_of(&lane) {
            A => Err(rejected(VoucherRejectReason::BadSignature)),
            B => {
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok(())
            }
            _ => Ok(()),
        }
    })
    .await?;
    assert_eq!(answered, Address::repeat_byte(0xC3));
    assert_eq!(started.elapsed(), Duration::from_secs(1));
    Ok(())
}

/// A standby that takes long to answer is waited for: no second standby is
/// asked beside it.
#[tokio::test(start_paused = true)]
async fn a_slow_standby_starts_no_second_one() -> anyhow::Result<()> {
    let sources = StaticSources::new(vec![lane(0xB2), lane(0xC3)])?;
    let holders = sources
        .holders()
        .into_iter()
        .map(|holder| crate::Holder {
            role: crate::SourceRole::Standby,
            ..holder
        })
        .collect();
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), holders);
    let asked = Mutex::new(Vec::new());
    let (answered, ()) = open_first(&mut set, &policy(None), |lane| {
        asked.lock().unwrap().push(provider_of(&lane));
        async {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok(())
        }
    })
    .await?;
    assert_eq!(answered, B);
    assert_eq!(*asked.lock().unwrap(), vec![B]);
    Ok(())
}

/// The only holder declines and the standby keeps failing: the give-up names
/// why the holder declined.
#[tokio::test(start_paused = true)]
async fn a_give_up_names_why_the_holder_declined() -> anyhow::Result<()> {
    let sources = StaticSources::new(vec![lane(0xA1), lane(0xB2)])?;
    let holders = b_stands_by(sources.holders());
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), holders);
    let limit = policy(Some(Duration::from_mins(10)));
    let opened = open_first(&mut set, &limit, |lane| async move {
        if provider_of(&lane) == A {
            return Err::<(), _>(rejected(VoucherRejectReason::BadSignature));
        }
        anyhow::bail!("connection reset")
    });
    let Err(err) = opened.await else {
        anyhow::bail!("no source answers");
    };
    assert!(err.downcast_ref::<GaveUp>().is_some(), "{err:#}");
    assert!(format!("{err:#}").contains("BadSignature"), "{err:#}");
    Ok(())
}

/// A holder that takes long to answer is waited for: no second holder is asked
/// beside it.
#[tokio::test(start_paused = true)]
async fn a_slow_holder_starts_no_second_one() -> anyhow::Result<()> {
    let sources = StaticSources::new(vec![lane(0xA1), lane(0xB2)])?;
    let mut set = SourceSet::new(&sources, [0; 32], Arc::default(), sources.holders());
    let asked = Mutex::new(Vec::new());
    let (answered, ()) = open_first(&mut set, &policy(None), |lane| {
        asked.lock().unwrap().push(provider_of(&lane));
        async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok(())
        }
    })
    .await?;
    assert_eq!(answered, A);
    assert_eq!(*asked.lock().unwrap(), vec![A]);
    Ok(())
}

/// Lanes whose first build fails.
struct FirstBuildFails(StaticSources<ScriptedSource>, std::sync::atomic::AtomicBool);

impl crate::SourceProvider for FirstBuildFails {
    type Source = ScriptedSource;

    fn discover(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn connect<'a>(
        &'a self,
        holder: &'a crate::Holder,
        ended: &'a tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        if !self.1.swap(true, Ordering::SeqCst) {
            return Box::pin(async { anyhow::bail!("rpc down") });
        }
        self.0.connect(holder, ended)
    }
}

/// The only holder's first lane build fails: it is built again after the
/// retry wait, and answers.
#[tokio::test(start_paused = true)]
async fn a_failed_build_is_tried_again() -> anyhow::Result<()> {
    let lanes = StaticSources::new(vec![lane(0xA1)])?;
    let holders = lanes.holders();
    let provider = FirstBuildFails(lanes, std::sync::atomic::AtomicBool::new(false));
    let mut set = SourceSet::new(&provider, [0; 32], Arc::default(), holders);
    let started = tokio::time::Instant::now();
    let limit = policy(Some(Duration::from_mins(10)));
    let (answered, ()) = open_first(&mut set, &limit, |_| async { Ok(()) }).await?;
    assert_eq!(answered, A);
    assert_eq!(started.elapsed(), crate::source_set::BUILD_RETRY_BASE);
    Ok(())
}

/// Each discovery finds one node, at 21 under a limit of 20, and `silent`
/// other asked nodes that give no answer.
struct OverLimit {
    silent: usize,
    discoveries: AtomicU32,
}

impl crate::SourceProvider for OverLimit {
    type Source = ScriptedSource;

    fn discover(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        use crate::targets::{Dropouts, NoServeTarget, no_serve_target_error};
        self.discoveries.fetch_add(1, Ordering::SeqCst);
        let round = no_serve_target_error(Dropouts {
            asked: 1 + self.silent,
            over_ceiling: 1,
            unreachable: self.silent,
            ..Dropouts::default()
        });
        let found = crate::targets::OverLimit {
            node_id: iroh::SecretKey::from_bytes(&[7; 32]).public(),
            operator: A,
            rtt_ms: 1.0,
            price: crate::PriceAboveLimit {
                lowest_quote: 21,
                limit: 20,
            },
            lacks: false,
        };
        Box::pin(async move { Err(NoServeTarget::with_over_limit(round, vec![found])) })
    }

    fn connect<'a>(
        &'a self,
        _holder: &'a crate::Holder,
        _ended: &'a tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        Box::pin(async { anyhow::bail!("a source above the limit gets no lane") })
    }
}

/// Each discovery meets a configuration fault, and the one origin asks for 21
/// under a limit of 20.
struct FaultyNodesDearOrigin;

impl crate::SourceProvider for FaultyNodesDearOrigin {
    type Source = ScriptedSource;

    fn discover(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        let fault = crate::targets::ResolveConfigFault("no answer verified".into());
        Box::pin(async move { Err(anyhow::Error::new(fault)) })
    }

    fn has_origins(&self) -> bool {
        true
    }

    fn discover_origins(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        let origin = crate::Holder {
            provider: B,
            coverage: None,
            rank: 1.0,
            discovered_holder: true,
            role: crate::SourceRole::Origin,
            over_limit: Some(crate::PriceAboveLimit {
                lowest_quote: 21,
                limit: 20,
            }),
        };
        Box::pin(async move { Ok(vec![origin]) })
    }

    fn connect<'a>(
        &'a self,
        _holder: &'a crate::Holder,
        _ended: &'a tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        Box::pin(async { anyhow::bail!("a source above the limit gets no lane") })
    }
}

/// A fetch in a terminal whose only source is an origin above the limit ends,
/// though no discovery ever completes, and says both.
#[tokio::test(start_paused = true)]
async fn a_config_fault_does_not_hold_a_fetch_over_the_limit() -> anyhow::Result<()> {
    let mut set = SourceSet::new(&FaultyNodesDearOrigin, [0; 32], Arc::default(), Vec::new());
    let stop = StopPolicy::new(true, None, Arc::new(ProgressClock::new()));
    let started = tokio::time::Instant::now();
    let err = tokio::time::timeout(
        Duration::from_hours(1),
        open_first(&mut set, &stop, |_| async { Ok(()) }),
    )
    .await?
    .err()
    .ok_or_else(|| anyhow::anyhow!("nothing serves"))?;
    assert!(err.downcast_ref::<crate::PriceAboveLimit>().is_some());
    let fault = err.downcast_ref::<crate::targets::ResolveConfigFault>();
    assert!(fault.is_some(), "{err:#}");
    assert_eq!(started.elapsed(), crate::source_set::DISCOVERY_BASE);
    Ok(())
}

/// A provider that builds a lane for [`A`] and discovers no other node.
struct OneLane;

impl crate::SourceProvider for OneLane {
    type Source = ScriptedSource;

    fn discover(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn connect<'a>(
        &'a self,
        _holder: &'a crate::Holder,
        _ended: &'a tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        Box::pin(async { Ok(lane(0xA1)) })
    }
}

/// The only node asks for funds on its lane, at 30. Under a limit of 20 the
/// fetch ends with the price and runs no funding step. Under 30 it runs one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_funding_refusal_above_the_limit_tops_nothing_up() -> anyhow::Result<()> {
    use crate::opened::fake_node::{Answer, FakeNode};
    let domain = decdn_incentive::operator_registry_domain(1, Address::repeat_byte(0x11));
    let answer = Answer::Refuse {
        error: StreamError::Unfunded,
        rate: 30,
    };
    let node = FakeNode::spawn(answer, domain.clone()).await?;
    let endpoint = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .relay_mode(iroh::RelayMode::Disabled)
        .bind()
        .await?;
    let conns = crate::Connections::new(endpoint.clone());
    // Each end below comes from the node's answer, so no clock decides it: the
    // stop policy of a terminal ends nothing, and an open waits long enough for
    // a busy machine.
    let wait = Duration::from_mins(10);
    let deadlines = crate::PullDeadlines::new(wait, wait, 0)?;
    for (limit, steps) in [(20, 0), (30, 1)] {
        let usable = crate::Holder {
            provider: A,
            coverage: None,
            rank: 1.0,
            discovered_holder: true,
            role: crate::SourceRole::Node,
            over_limit: None,
        };
        let mut set = SourceSet::new(&OneLane, [0; 32], Arc::default(), vec![usable]);
        let funder = FakeFunder::new(Recovery::Unavailable);
        let stop = StopPolicy::new(true, None, Arc::new(ProgressClock::new()));
        let gate = RecoveryGate::new();
        let fetch = first_open(&mut set, &stop, &funder, &gate, None, None, |lane| {
            let (conns, node, domain) = (&conns, &node, &domain);
            async move {
                let ctx = lane.ctx.lock().unwrap().clone();
                let ctx = ctx.with_provider(node.operator_address(), U256::ZERO, U256::ZERO);
                let namespace = decdn_protocol::client::NO_NAMESPACE;
                let span = (0, 0);
                let opened = crate::opened::discovery_open(
                    conns, &node.addr, &ctx, domain, [7; 32], namespace, span, wait,
                )
                .await?;
                let ledger = Arc::new(ctx.new_ledger());
                opened
                    .into_pull(&ctx, ledger, 0, limit, deadlines)
                    .map(|_| ())
            }
        });
        let err = fetch
            .await
            .err()
            .ok_or_else(|| anyhow::anyhow!("nothing serves"))?;
        assert_eq!(funder.calls().len(), steps, "under {limit}: {err:#}");
        let price = err.downcast_ref::<crate::PriceAboveLimit>();
        assert_eq!(price.is_some(), steps == 0, "{err:#}");
        let funding = err.downcast_ref::<crate::NoAffordableSource>();
        assert_eq!(funding.is_some(), steps == 1, "{err:#}");
    }
    endpoint.close().await;
    Ok(())
}

/// With every source above the price limit, a fetch in a terminal, which no
/// give-up ends, still ends with the price: at once when every asked node
/// answered, and after a second look when one did not.
#[tokio::test(start_paused = true)]
async fn a_fetch_whose_every_source_is_over_the_limit_ends() -> anyhow::Result<()> {
    for (silent, looks, within) in [
        (0, 1, Duration::ZERO),
        (1, 2, crate::source_set::DISCOVERY_BASE),
    ] {
        let provider = OverLimit {
            silent,
            discoveries: AtomicU32::new(0),
        };
        let mut set = SourceSet::new(&provider, [0; 32], Arc::default(), Vec::new());
        let stop = StopPolicy::new(true, None, Arc::new(ProgressClock::new()));
        let started = tokio::time::Instant::now();
        let err = tokio::time::timeout(
            Duration::from_hours(1),
            open_first(&mut set, &stop, |_| async { Ok(()) }),
        )
        .await?
        .err()
        .ok_or_else(|| anyhow::anyhow!("nothing serves"))?;
        let price = err.downcast_ref::<crate::PriceAboveLimit>();
        assert_eq!(price.map(|p| (p.lowest_quote, p.limit)), Some((21, 20)));
        assert_eq!(provider.discoveries.load(Ordering::SeqCst), looks);
        assert!(started.elapsed() <= within, "{:?}", started.elapsed());
    }
    Ok(())
}

/// Each discovery finds one node, at 21 under a limit of 20, and returns before
/// the other node it asked: that one stays silent for a second more.
#[derive(Default)]
struct SilentTail {
    discoveries: AtomicU32,
    tail: std::sync::atomic::AtomicBool,
    unheard: std::sync::atomic::AtomicBool,
}

impl crate::SourceProvider for SilentTail {
    type Source = ScriptedSource;

    fn discover(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        use std::sync::atomic::Ordering;
        self.discoveries.fetch_add(1, Ordering::SeqCst);
        self.tail.store(true, Ordering::SeqCst);
        self.unheard.store(false, Ordering::SeqCst);
        let found = crate::Holder {
            provider: Address::repeat_byte(0xA1),
            coverage: None,
            rank: 1.0,
            discovered_holder: true,
            role: crate::SourceRole::Node,
            over_limit: Some(crate::PriceAboveLimit {
                lowest_quote: 21,
                limit: 20,
            }),
        };
        Box::pin(async move { Ok(vec![found]) })
    }

    fn unheard(&self) -> bool {
        self.unheard.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn arrivals(&self) -> Option<crate::SourceStream<'_, crate::Holder>> {
        use std::sync::atomic::Ordering;
        self.tail
            .swap(false, Ordering::SeqCst)
            .then(|| {
                Box::pin(futures_util::stream::once(async {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    self.unheard.store(true, Ordering::SeqCst);
                }))
            })
            .map(|ended| -> crate::SourceStream<'_, crate::Holder> {
                use futures_util::StreamExt as _;
                Box::pin(ended.filter_map(|()| std::future::ready(None)))
            })
    }

    fn connect<'a>(
        &'a self,
        _holder: &'a crate::Holder,
        _ended: &'a tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        Box::pin(async { anyhow::bail!("a source above the limit gets no lane") })
    }
}

/// A node that is silent after its round returned may sell within the limit: the
/// open looks once more before the price ends it.
#[tokio::test(start_paused = true)]
async fn a_silent_late_node_gets_one_more_look() -> anyhow::Result<()> {
    let provider = SilentTail::default();
    let mut set = SourceSet::new(&provider, [0; 32], Arc::default(), Vec::new());
    let stop = StopPolicy::new(true, None, Arc::new(ProgressClock::new()));
    let opened = open_first(&mut set, &stop, |_| async { Ok(()) });
    let err = tokio::time::timeout(Duration::from_hours(1), opened)
        .await?
        .err()
        .ok_or_else(|| anyhow::anyhow!("nothing serves"))?;
    let price = err.downcast_ref::<crate::PriceAboveLimit>();
    assert!(price.is_some(), "{err:#}");
    let looks = provider
        .discoveries
        .load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(looks, 2);
    Ok(())
}
