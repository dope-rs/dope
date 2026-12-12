//! Typed startup plans for DNS transport resources and installation.
use std::mem;

use dope::core::driver;
use dope::core::driver::route::{Identity, KeyTag};
use dope::core::driver::settings;
use dope::core::driver::settings::{claim, errors};
use dope::core::io::datagram::ReceiveError;
use dope::manifold;
use dope::manifold::app::{creation, env};
use dope::manifold::client::session;
use dope::manifold::network::client::topology::plan::{Layout, Spec};
use dope::manifold::network::datagram::{plan, send};
use dope::manifold::network::wire;
use dope::manifold::service::{bindings::failures, health, sync};
use dope::manifold::timing;
use dope::net::{link::egress, tcp};
use dope::runtime::random;
use o3::{
    alloc,
    base::cell::region,
    buffer::pool::{self, Pool, Width, owners::Plain, state::Uninit},
    buffer::resident,
};
use session::ingress;

use crate::{
    Report, config,
    net::{Udp, entropy, stream},
    storage::{self, queries::index},
    wire::frames,
};

/// Failure to prepare a resolver topology plan.
#[derive(Debug)]
pub enum Prepare {
    Config(crate::config::Error),
    Datagram(manifold::ConfigError),
    Stream(errors::Claim),
    Egress {
        required_entries: egress::Entries,
        available_entries: egress::Entries,
        required_resident: egress::Resident,
        available_resident: egress::Resident,
    },
    Allocation(alloc::Exhausted),
    BufferLayout(pool::LayoutError),
}

/// Complete transport plan for one resolver.
pub struct Plan<
    DatagramTag: Identity,
    StreamTag: Identity,
    const OUTBOUND: usize,
    const LANES: usize,
    const ADDRESSES: usize,
    R,
> {
    report: R,
    packets: Pool<Uninit, Plain<Width<{ frames::MAX_QUERY_BYTES }>>>,
    datagram: plan::Plan<DatagramTag, send::Sourced, ()>,
    stream: Layout<StreamTag, 1>,
    egress: egress::Config,
}

impl<
    DatagramTag: Identity,
    StreamTag: Identity,
    const OUTBOUND: usize,
    const LANES: usize,
    const ADDRESSES: usize,
    R,
> Plan<DatagramTag, StreamTag, OUTBOUND, LANES, ADDRESSES, R>
{
    pub fn new(egress: egress::Config, report: R) -> Result<Self, Prepare> {
        let bytes = OUTBOUND
            .checked_mul(frames::MAX_QUERY_BYTES)
            .ok_or(Prepare::Config(config::Error::OutboundBytes {
                outbound: OUTBOUND,
                per_query: frames::MAX_QUERY_BYTES,
            }))?;
        let config = plan::Config::new(OUTBOUND, bytes, OUTBOUND).map_err(Prepare::Datagram)?;
        let layout = Width::new(OUTBOUND).map_err(Prepare::BufferLayout)?;
        let datagram = plan::Plan::new(config);
        let stream = Layout::new(1).map_err(Prepare::Stream)?;
        const ENTRIES: egress::Entries = egress::Entries::new(1);
        const RESIDENT: egress::Resident =
            egress::Resident::new(frames::MAX_STREAM_FRAME_BYTES as u32);
        let entries = egress.entries();
        let resident = egress.bytes();
        if entries < ENTRIES || resident < RESIDENT {
            return Err(Prepare::Egress {
                required_entries: ENTRIES,
                available_entries: entries,
                required_resident: RESIDENT,
                available_resident: resident,
            });
        }
        let packets = Pool::try_from(layout).map_err(Prepare::Allocation)?;
        Ok(Self {
            report,
            packets,
            datagram,
            stream,
            egress,
        })
    }

    pub fn bind<'life, 's: 'life, 'd: 's>(
        self,
        storage: &'life storage::State<'s, 'd, LANES, ADDRESSES>,
        driver: &mut driver::Local<'d>,
        packet: region::Seed<'d, DatagramTag::Path>,
        client: region::Seed<'d, StreamTag::Path>,
        domains: &'d mut <Self as settings::Resource>::Domains,
    ) -> Result<
        crate::Resolver<'life, 's, 'd, DatagramTag, StreamTag, LANES, ADDRESSES, R>,
        creation::Error,
    >
    where
        StreamTag: 'd,
        R: Report,
    {
        let config = &storage.queries.config;
        let stream = self.stream.into_plan(
            Spec::new(config.refresh.backoff.base, config.refresh.backoff.max)
                .map_err(creation::Error::Retry)?
                .with_egress(self.egress),
        );
        let udp_rng = entropy::Datagram::new(
            random::Root::try_acquire(driver).map_err(creation::Error::RootExhausted)?,
        );
        let datagram = Udp::bind(
            self.datagram,
            self.packets,
            storage,
            udp_rng,
            self.report,
            driver,
            (packet, &mut domains.0),
        )?;
        let tcp_rng = entropy::Stream::new(
            random::Root::try_acquire(driver).map_err(creation::Error::RootExhausted)?,
        );
        let logic = stream::Logic::new(storage, tcp_rng);
        let limits = ingress::Plan::none();
        let peers = stream::Set::new(storage);
        let set = peers.snapshot();
        let hash = random::HashState::new(driver, health::Domain::for_id(StreamTag::ID.raw()));
        let (origin, leaf) = client.split();
        let stream = stream.bind(wire::Identity, hash, origin, leaf, &mut domains.1);
        let stream = stream.watch::<
            _, _, _, _, sync::Replace, index::Server,
            env::Bundle<tcp::Tcp, wire::Identity, timing::Balanced>,
            { config::MAX_SERVERS },
        >(limits, failures::Root, logic, set, peers, driver)?;
        Ok(crate::Resolver { datagram, stream })
    }
}

impl<
    DatagramTag: Identity,
    StreamTag: Identity,
    const OUTBOUND: usize,
    const LANES: usize,
    const ADDRESSES: usize,
    R,
> settings::Resource for Plan<DatagramTag, StreamTag, OUTBOUND, LANES, ADDRESSES, R>
{
    type Domains = (
        resident::Domain,
        <Layout<StreamTag, 1> as settings::Resource>::Domains,
    );

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        let needs = needs.include(
            self.datagram.claim().receive(
                settings::Datagram::fixed::<2, { frames::EDNS_PAYLOAD as u32 }>()
                    .receive()
                    .into(),
            ),
        )?;
        settings::Resource::include_in(&self.stream, needs)
    }
}

const _: () = {
    assert!(
        mem::size_of::<Plan<KeyTag<0>, KeyTag<1>, 1, 1, 1, fn(ReceiveError)>>()
            == mem::size_of::<(
                Pool<Uninit, Plain<Width<{ frames::MAX_QUERY_BYTES }>>>,
                plan::Plan<KeyTag<0>, send::Sourced, ()>,
                Layout<KeyTag<1>, 1>,
                egress::Config,
                fn(ReceiveError)
            )>()
    );
};
