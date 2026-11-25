use std::cmp;

use crate::network::connection::egress::credit::wait::{
    store::Nodes,
    tree::{Index, Node, Oldest},
};

enum Tilt {
    Left(Index),
    Level,
    Right(Index),
}

pub(super) struct Edit<'a, 'b>(&'a mut Nodes<'b>);

impl<'a, 'b> Edit<'a, 'b> {
    pub(super) const fn new(nodes: &'a mut Nodes<'b>) -> Self {
        Self(nodes)
    }

    fn left(&mut self, parent: Index, child: Option<Index>) {
        self.0.get_mut(parent).left = child;
        if let Some(child) = child {
            self.0.get_mut(child).parent = Some(parent);
        }
    }

    fn right(&mut self, parent: Index, child: Option<Index>) {
        self.0.get_mut(parent).right = child;
        if let Some(child) = child {
            self.0.get_mut(child).parent = Some(parent);
        }
    }

    fn splice(&mut self, parent: Index, index: Index, child: Option<Index>) {
        if self.0.get(parent).left == Some(index) {
            self.left(parent, child);
        } else {
            self.right(parent, child);
        }
    }

    fn update(&mut self, index: Index) {
        let node = self.0.get(index);
        let (left, right) = (node.left, node.right);
        let own = Some(Oldest {
            ticket: node.ticket,
            lane: index,
        });
        let oldest = Oldest::best(
            Oldest::best(Oldest::at(self.0, left), own),
            Oldest::at(self.0, right),
        );
        let height = cmp::max(Node::height(self.0, left), Node::height(self.0, right)) + 1;
        let node = self.0.get_mut(index);
        node.height = height;
        node.oldest = oldest;
    }

    fn tilt(&self, index: Index) -> Tilt {
        let node = self.0.get(index);
        let left = Node::height(self.0, node.left);
        let right = Node::height(self.0, node.right);
        if left > right + 1 {
            return node.left.map_or(Tilt::Level, Tilt::Left);
        }
        if right > left + 1 {
            return node.right.map_or(Tilt::Level, Tilt::Right);
        }
        Tilt::Level
    }

    fn rotate_left(&mut self, index: Index, pivot: Index) -> Index {
        let middle = self.0.get(pivot).left;
        self.right(index, middle);
        self.left(pivot, Some(index));
        self.update(index);
        pivot
    }

    fn rotate_right(&mut self, index: Index, pivot: Index) -> Index {
        let middle = self.0.get(pivot).right;
        self.left(index, middle);
        self.right(pivot, Some(index));
        self.update(index);
        pivot
    }

    fn rebalance(&mut self, index: Index) -> Index {
        let root = match self.tilt(index) {
            Tilt::Left(mut pivot) => {
                let node = self.0.get(pivot);
                if let Some(child) = node.right
                    && Node::height(self.0, node.right) > Node::height(self.0, node.left)
                {
                    pivot = self.rotate_left(pivot, child);
                    self.left(index, Some(pivot));
                }
                self.rotate_right(index, pivot)
            }
            Tilt::Right(mut pivot) => {
                let node = self.0.get(pivot);
                if let Some(child) = node.left
                    && Node::height(self.0, node.left) > Node::height(self.0, node.right)
                {
                    pivot = self.rotate_right(pivot, child);
                    self.right(index, Some(pivot));
                }
                self.rotate_left(index, pivot)
            }
            Tilt::Level => index,
        };
        self.update(root);
        root
    }

    pub(super) fn insert(&mut self, root: Option<Index>, index: Index) -> Index {
        let Some(root) = root else {
            return index;
        };
        if (self.0.get(index).resident, index) < (self.0.get(root).resident, root) {
            let left = self.insert(self.0.get(root).left, index);
            self.left(root, Some(left));
        } else {
            let right = self.insert(self.0.get(root).right, index);
            self.right(root, Some(right));
        }
        self.rebalance(root)
    }

    fn minimum(&self, mut root: Index) -> (Index, Option<Index>) {
        let mut parent = None;
        while let Some(left) = self.0.get(root).left {
            parent = Some(root);
            root = left;
        }
        (root, parent)
    }

    fn replace(
        &mut self,
        root: &mut Option<Index>,
        parent: Option<Index>,
        index: Index,
        child: Option<Index>,
    ) {
        match parent {
            Some(parent) => self.splice(parent, index, child),
            None => {
                *root = child;
                if let Some(child) = child {
                    self.0.get_mut(child).parent = None;
                }
            }
        }
    }

    fn restore(&mut self, root: &mut Option<Index>, mut current: Option<Index>) {
        while let Some(index) = current {
            let parent = self.0.get(index).parent;
            let balanced = self.rebalance(index);
            if balanced != index {
                self.replace(root, parent, index, Some(balanced));
            }
            current = parent;
        }
    }

    pub(super) fn remove(&mut self, mut root: Option<Index>, index: Index) -> Option<Index> {
        let node = self.0.get(index);
        let parent = node.parent;
        let (child, start) = match (node.left, node.right) {
            (None, child) | (child, None) => (child, parent),
            (Some(left), Some(right)) => {
                let (next, previous) = self.minimum(right);
                if let Some(previous) = previous {
                    let child = self.0.get(next).right;
                    self.left(previous, child);
                    self.right(next, Some(right));
                }
                self.left(next, Some(left));
                (Some(next), Some(previous.unwrap_or(next)))
            }
        };
        self.replace(&mut root, parent, index, child);
        self.restore(&mut root, start);
        root
    }
}
