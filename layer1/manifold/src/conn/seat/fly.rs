/// how an answer was sent, with the entries left
pub enum Fly<A, B> {
    None(A),
    Gone(B),
    New(B),
    Old(B),
}
