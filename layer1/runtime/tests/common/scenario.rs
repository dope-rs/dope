use dope_core::driver::settings;
use dope_runtime::shutdown;
use dope_test::harness::Executor;
use o3::base::Either;

#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core)]
pub struct Empty {}

pub const THROUGHPUT: settings::Config = settings::Config::for_profile::<Profile>();
pub const QUIC: settings::Config = settings::Config::new(
    settings::QueueLayout::fixed::<256, 1024>(),
    settings::Schedule::DEFAULT,
    settings::FileSlots::fixed::<0, 16>(),
    settings::Datagram::fixed::<2, 8>().receive(),
    settings::Progress::Prompt,
);

type Failure = Either<shutdown::CreateError, shutdown::FireError>;

pub trait Shutdown: Sized {
    fn try_stopped(config: settings::Config) -> Result<Self, Failure>;
}

impl Shutdown for Executor<shutdown::Source> {
    fn try_stopped(config: settings::Config) -> Result<Self, Failure> {
        let (source, trigger) = shutdown::Pair::new()?.split();
        trigger.fire().map_err(Either::Right)?;
        Ok(Executor(source, config))
    }
}

struct Profile;

impl settings::Profile for Profile {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<4096, 65_536>();
    const RECEIVE: settings::Receive = settings::Receive::fixed::<1024, { 64 * 1024 }>();
}
