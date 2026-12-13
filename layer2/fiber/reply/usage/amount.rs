use o3::depot::queue::pool::fair::credit;

pub trait Amount: Copy + Eq {
    type Packed: credit::Packed;

    fn packed(self) -> Self::Packed;
}
