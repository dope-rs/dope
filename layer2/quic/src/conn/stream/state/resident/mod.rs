use crate::conn::stream::resident::MAX_GENERATION;
use o3::depot::map::keyed::spool::sparse;

type Store = sparse::Table<node::Node, table::Hash, MAX_GENERATION>;

pub(in crate::conn) mod events;
pub(in crate::conn::stream) mod node;
pub(in crate::conn) mod scopes;
pub(in crate::conn) mod sides;
pub(in crate::conn::stream) mod table;
